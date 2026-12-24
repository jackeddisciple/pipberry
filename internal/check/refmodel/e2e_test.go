package refmodel

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/format"
)

// bucket is an in-memory object store with create-if-absent puts.
type bucket map[string][]byte

func (b bucket) createIfAbsent(key string, body []byte) bool {
	if _, ok := b[key]; ok {
		return false
	}
	b[key] = bytes.Clone(body)
	return true
}

func (b bucket) Segment(key string) (SegmentInfo, bool) {
	raw, ok := b[key]
	if !ok {
		return SegmentInfo{}, false
	}
	seg, err := format.DecodeSegment(raw)
	if err != nil {
		return SegmentInfo{}, false
	}
	return SegmentInfoOf(seg), true
}

// replay rebuilds a group from the bucket alone, walking log keys in order.
func (b bucket) replay(cg string) (*Model, error) {
	var keys []string
	for k := range b {
		if strings.HasPrefix(k, "cg/"+cg+"/log/") {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	m := New(Config{}, b)
	for _, k := range keys {
		if err := m.ApplyBytes(b[k]); err != nil {
			return m, err
		}
	}
	return m, nil
}

func golden(t *testing.T, name, cg string) State {
	root := filepath.Join("../../../testdata/formats", name)
	b := bucket{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		b[filepath.ToSlash(rel)], err = os.ReadFile(path)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := b.replay(cg)
	if err != nil {
		t.Fatal(err)
	}
	return m.State()
}

func TestGoldenInlineReplays(t *testing.T) {
	s := golden(t, "inline", "clicks.g0")
	if s.Head != 3 || len(s.Partitions) != 2 || s.Partitions[0].NextOffset != 3 || s.Partitions[1].NextOffset != 1 {
		t.Fatalf("state %+v", s)
	}
}

func TestGoldenSnapshotReplays(t *testing.T) {
	s := golden(t, "snapshot", testCG)
	if s.Head != 6 || s.Epoch != 3 || s.Owner != "agent-c" || s.Sealed {
		t.Fatalf("state %+v", s)
	}
	if p := s.Partitions[0]; p.NextOffset != 2 || p.LogStart != 1 {
		t.Fatalf("partition %+v", p)
	}
	if pr := s.Producers[0]; pr.LastSeq != 0 || len(pr.Recent) != 1 || pr.Recent[0] != (Batch{Seq: 0, First: 0, Last: 1}) {
		t.Fatalf("producer %+v", pr)
	}
}

// writer is a minimal owner that encodes real segments and commit records and
// stores them with create-if-absent, using the model as its view of the head.
type writer struct {
	t      *rapid.T
	b      bucket
	live   *Model
	ms     int64
	nonce  byte
	nexSeq map[producerKey]uint64
}

func (w *writer) head() State { return w.live.State() }

func (w *writer) commit(c *format.Commit) {
	raw, err := format.EncodeCommit(c)
	if err != nil {
		w.t.Fatalf("encode gen %d: %v", c.Gen, err)
	}
	if !w.b.createIfAbsent(format.LogKey(testCG, c.Gen), raw) {
		w.t.Fatalf("slot %d already taken", c.Gen)
	}
	if err := w.live.ApplyBytes(raw); err != nil {
		w.t.Fatalf("live model rejected gen %d %s: %v", c.Gen, c.Kind, err)
	}
}

func (w *writer) record(kind format.Kind, agent string) *format.Commit {
	s := w.head()
	w.ms += 250
	w.nonce++
	c := &format.Commit{
		Format: 1, Cluster: testCluster, CG: testCG, Gen: s.Head + 1, Kind: kind, Epoch: s.Epoch,
		Writer:    format.Writer{Agent: agent, Attempt: format.NewULID(uint64(w.ms), [10]byte{w.nonce})},
		CreatedMs: w.ms,
	}
	if s.Head > 0 {
		c.Prev = &format.PrevLink{Gen: s.Head, SHA256: s.HeadHash}
	}
	return c
}

// inlined moves the blocks of entries out of the segment upload put them in.
func (w *writer) inlined(entries []format.Entry) []format.Entry {
	for i := range entries {
		for j := range entries[i].Blocks {
			b := &entries[i].Blocks[j]
			b.Data = w.b[b.Segment][b.Range.Offset:][:b.Range.Length]
			b.Segment, b.Range = "", format.ByteRange{}
		}
	}
	return entries
}

// upload writes a segment whose only intent is the next slot and returns the
// entries a commit at that slot would carry.
func (w *writer) upload(owner string) []format.Entry {
	s := w.head()
	hdr := format.SegmentHeader{WriterEpoch: s.Epoch, CreatedMs: w.ms, WriterAgent: owner, Intents: []format.Intent{{CG: testCG, Gen: s.Head + 1}}}
	sw, err := format.NewSegmentWriter(hdr)
	if err != nil {
		w.t.Fatal(err)
	}
	var entries []format.Entry
	pending := map[producerKey]uint64{}
	for _, part := range rapid.SliceOfNDistinct(rapid.SampledFrom(parts), 1, 2, func(p format.PartitionRef) uint32 { return p.Partition }).Draw(w.t, "parts") {
		e := format.Entry{Topic: part.Topic, Partition: part.Partition}
		for _, ps := range s.Partitions {
			if ps.Topic == part.Topic && ps.Partition == part.Partition {
				e.Offsets.First = ps.NextOffset
			}
		}
		e.Offsets.Last = e.Offsets.First - 1
		for range rapid.IntRange(1, 2).Draw(w.t, "blocks") {
			prod := rapid.SampledFrom(producers).Draw(w.t, "producer")
			k := producerKey{part: part, id: prod}
			blk := format.Block{Topic: part.Topic, Partition: part.Partition, Producer: prod, Seq: w.nexSeq[k] + pending[k]}
			pending[k]++
			for range rapid.IntRange(1, 3).Draw(w.t, "records") {
				blk.Records = append(blk.Records, format.Record{Key: []byte("k"), Value: rapid.SliceOfN(rapid.Byte(), 0, 32).Draw(w.t, "value")})
			}
			loc, err := sw.Append(&blk)
			if err != nil {
				w.t.Fatal(err)
			}
			e.Blocks = append(e.Blocks, format.BlockRef{
				Range: format.ByteRange{Offset: loc.Offset, Length: loc.Length}, SHA256: loc.SHA256,
				Records: uint32(len(blk.Records)), Producer: format.ProducerSeq{ID: prod, Seq: blk.Seq},
			})
			e.Offsets.Last += uint64(len(blk.Records))
		}
		entries = append(entries, e)
	}
	body, err := sw.Finish()
	if err != nil {
		w.t.Fatal(err)
	}
	key := format.SegmentKey(w.ms, owner, s.Epoch, format.NewULID(uint64(w.ms), [10]byte{0xee, w.nonce}))
	w.nonce++
	if !w.b.createIfAbsent(key, body) {
		w.t.Fatalf("segment key collision %s", key)
	}
	for i := range entries {
		for j := range entries[i].Blocks {
			entries[i].Blocks[j].Segment = key
		}
	}
	return entries
}

func (w *writer) acked(entries []format.Entry) {
	for _, e := range entries {
		for _, b := range e.Blocks {
			w.nexSeq[producerKey{part: e.Ref(), id: b.Producer.ID}]++
		}
	}
}

// Real segments and commit records written through create-if-absent replay
// from the bucket alone to exactly the writer's state. Orphaned segments can
// never be committed, and corruption anywhere in the chain or in a referenced
// segment stops the replay.
func TestEndToEndBucketReplay(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := &writer{t: t, b: bucket{}, nexSeq: map[producerKey]uint64{}}
		w.live = New(Config{}, w.b)
		g := w.record(format.KindGenesis, "admin")
		g.Epoch = 1
		g.Genesis = &format.Genesis{Owner: "agent-a", Partitions: parts}
		w.commit(g)
		owner := "agent-a"
		var orphans [][]format.Entry

		for range rapid.IntRange(1, 25).Draw(t, "steps") {
			switch rapid.SampledFrom([]string{"append", "append", "append", "inline", "orphan", "takeover"}).Draw(t, "op") {
			case "inline":
				c := w.record(format.KindAppend, owner)
				c.Format, c.Entries = format.InlineCommitFormat, w.inlined(w.upload(owner))
				w.commit(c)
				w.acked(c.Entries)
			case "append":
				entries := w.upload(owner)
				c := w.record(format.KindAppend, owner)
				c.Entries = entries
				w.commit(c)
				w.acked(entries)
			case "orphan":
				// The owner uploads for slot h+1 but a takeover fills it first.
				orphans = append(orphans, w.upload(owner))
				fallthrough
			case "takeover":
				owner = rapid.SampledFrom(agents).Filter(func(a string) bool { return a != owner }).Draw(t, "new owner")
				c := w.record(format.KindEpochChange, owner)
				c.Change = &format.EpochChange{From: c.Epoch, Owner: owner, Reason: format.ReasonTakeover}
				c.Epoch++
				w.commit(c)
			}
		}

		for _, entries := range orphans {
			c := w.record(format.KindAppend, owner)
			c.Entries = w.rebase(entries)
			before := w.live.State()
			if err := w.live.Apply(c); !errors.Is(err, ErrIntent) {
				t.Fatalf("orphan referenced at gen %d: got %v, want ErrIntent", c.Gen, err)
			}
			if diff := cmp.Diff(before, w.live.State()); diff != "" {
				t.Fatal("rejected orphan changed state")
			}
		}

		replayed, err := w.b.replay(testCG)
		if err != nil {
			t.Fatalf("replay: %v", err)
		}
		if diff := cmp.Diff(w.live.State(), replayed.State()); diff != "" {
			t.Fatalf("replay diverged (-live +replay):\n%s", diff)
		}

		head := w.head().Head
		if head > 1 {
			gen := rapid.Uint64Range(1, head-1).Draw(t, "corrupt gen")
			key := format.LogKey(testCG, gen)
			orig := w.b[key]
			bad := bytes.Clone(orig)
			bad[rapid.IntRange(0, len(bad)-1).Draw(t, "byte")] ^= byte(1 << rapid.IntRange(0, 7).Draw(t, "bit"))
			w.b[key] = bad
			if _, err := w.b.replay(testCG); err == nil {
				t.Fatalf("bit flip in gen %d of %d went unnoticed", gen, head)
			}
			w.b[key] = orig
		}

		var refs []string
		for k := range w.b {
			if strings.HasPrefix(k, "seg/") {
				refs = append(refs, k)
			}
		}
		slices.Sort(refs)
		if len(refs) > 0 {
			key := rapid.SampledFrom(refs).Draw(t, "corrupt segment")
			orig := w.b[key]
			bad := bytes.Clone(orig)
			bad[rapid.IntRange(0, len(bad)-1).Draw(t, "seg byte")] ^= 0x10
			w.b[key] = bad
			_, err := w.b.replay(testCG)
			referenced := w.referenced(key)
			if referenced && !errors.Is(err, ErrUnknownSegment) {
				t.Fatalf("corrupt referenced segment: %v", err)
			}
			if !referenced && err != nil {
				t.Fatalf("corrupt orphan broke replay: %v", err)
			}
			w.b[key] = orig
		}
	})
}

// rebase moves entries onto the current next offsets, so that only the intent
// rule can reject them.
func (w *writer) rebase(entries []format.Entry) []format.Entry {
	out := slices.Clone(entries)
	for i := range out {
		for _, ps := range w.head().Partitions {
			if ps.Topic == out[i].Topic && ps.Partition == out[i].Partition {
				out[i].Offsets.Last = ps.NextOffset + out[i].Offsets.Last - out[i].Offsets.First
				out[i].Offsets.First = ps.NextOffset
			}
		}
	}
	return out
}

func (w *writer) referenced(seg string) bool {
	for k, raw := range w.b {
		if !strings.HasPrefix(k, "cg/") {
			continue
		}
		c, err := format.DecodeCommit(raw)
		if err != nil {
			continue
		}
		for _, e := range c.Entries {
			for _, b := range e.Blocks {
				if b.Segment == seg {
					return true
				}
			}
		}
	}
	return false
}
