package reader

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func inlineWorld(t testing.TB) (*world, *memory.Store) {
	w, s := memWorld(t, memory.Config{})
	w.inline = format.MaxInline
	return w, s
}

// together appends one record for each of n producers in one commit.
func (w *world) together(n int) {
	w.t.Helper()
	var refs []core.ClientRef
	for i := range n {
		id := prodA
		id[14] = byte(i + 1)
		refs = append(refs, w.d.Call("w", writer.Produce{Topic: p0.Topic, Partition: p0.Partition, Producer: id, Seq: w.seq, Records: []format.Record{{Value: []byte{byte(w.seq), byte(i)}}}}))
	}
	for i, ref := range refs {
		res := w.await(ref).(writer.Result)
		if res.Code != core.Committed {
			w.t.Fatalf("append: %+v", res)
		}
		w.sent[res.Offsets.First] = []format.Record{{Value: []byte{byte(w.seq), byte(i)}}}
	}
	w.seq++
}

// Reading the chain is reading the data, so the head costs a consumer nothing
// more.
func TestInlineBlocksComeWithTheChain(t *testing.T) {
	w, s := inlineWorld(t)
	w.addWriter()
	for range 4 {
		w.produce(2)
	}
	r := w.addReader("c1")
	before := s.Usage()
	res := w.fetch(r, Fetch{})
	w.check(res, 0)
	if used := s.Usage().Sub(before); len(res.Records) != 8 || used.Get != 5+1 {
		t.Fatalf("%d records for %v, want five records of the log and a probe", len(res.Records), used)
	}
	before = s.Usage()
	ref := w.d.Call(r, Fetch{Topic: p0.Topic, Partition: p0.Partition, Offset: 8, Mode: Fresh})
	w.await(ref)
	w.produce(1)
	res = w.fetch(r, Fetch{Offset: 8, Mode: Fresh})
	w.check(res, 8)
	if used := s.Usage().Sub(before); len(res.Records) != 1 || used.Get != 1+2 {
		t.Fatalf("%d records for %v, want a probe, the new record and another probe", len(res.Records), used)
	}
}

// Below the checkpoint a reader starts from it has only the names. One read of
// a record gets all it holds.
func TestAnInlineBlockIsReadFromItsRecord(t *testing.T) {
	w, s := inlineWorld(t)
	w.addCheckpointingWriter(6)
	for range 5 {
		w.together(3)
	}
	w.d.RunUntilIdle(time.Second)
	r := w.addReader("c1")
	w.fetch(r, Fetch{Offset: 1 << 40})
	before := s.Usage()
	res := w.fetch(r, Fetch{Offset: 4})
	w.check(res, 4)
	if used := s.Usage().Sub(before); len(res.Records) != 11 || used.Get != 4 {
		t.Fatalf("%d records for %v, want one read for each of 4 commits", len(res.Records), used)
	}
	before = s.Usage()
	w.check(w.fetch(r, Fetch{Offset: 3}), 3)
	if used := s.Usage().Sub(before); used.Get != 0 {
		t.Fatalf("what came along with offset 4 was read again: %v", used)
	}
}

func TestFetchesShareTheReadOfARecord(t *testing.T) {
	w, s := inlineWorld(t)
	w.addCheckpointingWriter(2)
	w.together(4)
	w.d.RunUntilIdle(time.Second)
	r := w.addReaderWith(Config{Cluster: "c1", Cache: NewLRU(0)})
	w.fetch(r, Fetch{Offset: 1 << 40})
	before := s.Usage()
	var refs []core.ClientRef
	for off := range uint64(4) {
		refs = append(refs, w.d.Call(r, Fetch{Topic: p0.Topic, Partition: p0.Partition, Offset: off, MaxBytes: 1 + 1000*int(off%2)}))
	}
	for off, ref := range refs {
		res := w.await(ref).(Result)
		w.check(res, uint64(off))
		if want := []int{1, 3, 1, 1}[off]; len(res.Records) != want {
			t.Fatalf("offset %d: %d records, want %d", off, len(res.Records), want)
		}
	}
	if used := s.Usage().Sub(before); used.Get != 1 {
		t.Fatalf("four fetches of one commit used %v", used)
	}
}

func TestInlineDamageIsRetriedAndNeverServed(t *testing.T) {
	w, s := inlineWorld(t)
	w.addCheckpointingWriter(4)
	for range 3 {
		w.produce(2)
	}
	w.d.RunUntilIdle(time.Second)
	key := format.LogKey(cg, 3)
	r := w.addReader("c1")
	w.fetch(r, Fetch{Offset: 1 << 40})
	s.Inject(memory.Rule{Op: store.OpGet, Key: key, Times: DefaultCorruptRetries, Fault: memory.Fault{Corrupt: true}})
	w.check(w.fetch(r, Fetch{}), 0)

	good := get(t, s, key)
	r = w.addReader("c1")
	w.fetch(r, Fetch{Offset: 1 << 40})
	overwrite(t, s, key, append(good[:len(good)-1:len(good)-1], ' '))
	before := s.Usage()
	if res := w.fetch(r, Fetch{Offset: 2, MaxBytes: 1}); res.Code != core.Unavailable || !strings.Contains(res.Reason, "corrupt") || !strings.Contains(res.Reason, key) {
		t.Fatalf("got %+v", res)
	}
	if used := s.Usage().Sub(before); used.Get != 1+DefaultCorruptRetries {
		t.Fatalf("used %v", used)
	}
	overwrite(t, s, key, good)
	w.check(w.fetch(r, Fetch{Offset: 2}), 2)
}

// The record is gone, or something else is in its place, as when a late
// takeover lands where a pruned one was. Either is out of range after a trim
// and a loss without one.
func TestAnInlineBlockThatIsNotThere(t *testing.T) {
	for name, lose := range map[string]func(w *world, s *memory.Store, gen uint64){
		"gone": func(_ *world, s *memory.Store, gen uint64) { s.Delete(context.Background(), format.LogKey(cg, gen)) },
		"another record": func(w *world, s *memory.Store, gen uint64) {
			c, err := format.DecodeCommit(get(w.t, s, format.LogKey(cg, gen)))
			if err != nil {
				w.t.Fatal(err)
			}
			other := &format.Commit{Format: 1, Cluster: "c1", CG: cg, Gen: gen, Kind: format.KindEpochChange, Epoch: 2, Writer: format.Writer{Agent: "agent-z", Attempt: c.Writer.Attempt}, Prev: c.Prev, CreatedMs: c.CreatedMs,
				Change: &format.EpochChange{From: 1, Owner: "agent-z", Reason: format.ReasonTakeover}}
			raw, err := format.EncodeCommit(other)
			if err != nil {
				w.t.Fatal(err)
			}
			overwrite(w.t, s, format.LogKey(cg, gen), raw)
		},
	} {
		w, s := inlineWorld(t)
		w.addCheckpointingWriter(4)
		for range 3 {
			w.produce(4)
		}
		w.d.RunUntilIdle(time.Second)
		trimmed := w.addReaderWith(Config{Cluster: "c1", RefreshInterval: time.Hour, Cache: NewLRU(0)})
		lost := w.addReaderWith(Config{Cluster: "c1", Cache: NewLRU(0)})
		w.fetch(trimmed, Fetch{Offset: 1 << 40})
		w.fetch(lost, Fetch{Offset: 1 << 40})
		lose(w, s, 3)
		if res := w.fetch(lost, Fetch{Offset: 4}); res.Code != core.Unavailable || !strings.Contains(res.Reason, format.LogKey(cg, 3)) || !strings.Contains(res.Reason, "missing") {
			t.Fatalf("%s: %+v", name, res)
		}
		w.trim(8)
		if res := w.fetch(trimmed, Fetch{Offset: 4}); res.Code != core.OffsetOutOfRange || res.LogStart != 8 {
			t.Fatalf("%s after a trim: %+v", name, res)
		}
		w.check(w.fetch(trimmed, Fetch{Offset: 8}), 8)
	}
}

// Sizes count the same wherever the blocks are.
func TestInlineBlocksCountTowardsBudgets(t *testing.T) {
	var limited, kept [2][]uint64
	for i, inline := range []int{0, format.MaxInline} {
		w, _ := memWorld(t, memory.Config{})
		w.inline = inline
		w.addCheckpointingWriter(5)
		for range 8 {
			w.produce(2)
		}
		w.d.RunUntilIdle(time.Second)
		r := w.addReader("c1")
		for limit := 1; limit < 2000; limit += 90 {
			limited[i] = append(limited[i], uint64(len(w.fetch(r, Fetch{MaxBytes: limit}).Records)))
			res := w.retain(r, Retain{Bytes: int64(limit)})
			if len(res.Trims) == 1 {
				kept[i] = append(kept[i], res.Trims[0].LogStart)
			}
		}
	}
	if diff := cmp.Diff(limited[0], limited[1]); diff != "" {
		t.Fatalf("fetches of so many bytes (-segments +inline):\n%s", diff)
	}
	if diff := cmp.Diff(kept[0], kept[1]); diff != "" || len(kept[0]) == 0 {
		t.Fatalf("retention by size (-segments +inline):\n%s", diff)
	}
}

// Whatever mix of the two a log is, it reads the same from any start.
func TestAMixedLogServesTheSameFromCheckpointsAndFromTheLog(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.inline = 180
	w.addCheckpointingWriter(8)
	for range 60 {
		w.d.Advance(3 * time.Millisecond)
		w.produce(1 + int(w.seq%3))
	}
	w.d.RunUntilIdle(time.Second)
	formats := map[int]int{}
	for gen := uint64(2); gen <= 61; gen++ {
		c, err := format.DecodeCommit(get(t, s, format.LogKey(cg, gen)))
		if err != nil {
			t.Fatal(err)
		}
		formats[c.Format]++
	}
	if formats[format.CommitFormat] < 10 || formats[format.InlineCommitFormat] < 10 {
		t.Fatalf("commits by format %v", formats)
	}
	replayed := w.addReaderWith(Config{Cluster: "c1", NoCheckpoints: true})
	loaded := w.addReader("c1")
	small := w.addReaderWith(Config{Cluster: "c1", Cache: NewLRU(1000)})
	want := w.readAll(replayed, 0)
	for _, r := range []string{loaded, small} {
		if diff := cmp.Diff(want, w.readAll(r, 0)); diff != "" {
			t.Fatalf("records (-replayed +%s):\n%s", r, diff)
		}
	}
}
