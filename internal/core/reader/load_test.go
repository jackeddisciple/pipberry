package reader

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func (w *world) addCheckpointingWriter(every uint64) {
	w.t.Helper()
	wr, err := writer.New(writer.Config{Cluster: "c1", CG: cg, Agent: "agent-a", Partitions: []format.PartitionRef{p0, {Topic: "orders", Partition: 1}}, MaxBatchDelay: time.Millisecond, CheckpointEvery: every, InlineBytes: w.inline}, nil)
	if err != nil {
		w.t.Fatal(err)
	}
	w.d.Add("w", wr, 1)
	w.d.Start("w")
}

func (w *world) readAll(node string, from uint64) []Record {
	w.t.Helper()
	var out []Record
	for {
		res := w.fetch(node, Fetch{Offset: from, MaxBytes: 200})
		w.check(res, from)
		if len(res.Records) == 0 {
			return out
		}
		out = append(out, res.Records...)
		from += uint64(len(res.Records))
	}
}

// A reader that starts from checkpoints serves what one that replayed the
// log does, times included, for a fraction of the reads.
func TestAColdStartFromCheckpointsServesTheSame(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addCheckpointingWriter(8)
	for range 60 {
		w.d.Advance(7 * time.Millisecond)
		w.produce(2)
	}
	before := s.Usage()
	r := w.addReader("c1")
	w.fetch(r, Fetch{Offset: 1 << 40})
	if used := s.Usage().Sub(before); used.Get > 20 || used.List != 2 {
		t.Fatalf("a cold start over 61 records used %v", used)
	}
	replayed := w.addReaderWith(Config{Cluster: "c1", NoCheckpoints: true})
	if diff := cmp.Diff(w.readAll(replayed, 0), w.readAll(r, 0)); diff != "" {
		t.Fatalf("records (-replayed +loaded):\n%s", diff)
	}
	w.produce(1)
	if res := w.fetch(r, Fetch{Offset: 120, Mode: Fresh}); len(res.Records) != 1 {
		t.Fatalf("a loaded reader does not go on: %+v", res)
	}
}

func TestALoadedReaderKnowsTheLogStart(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addCheckpointingWriter(8)
	for range 30 {
		w.produce(1)
	}
	if r := w.await(w.d.Call("w", writer.Trim{Topic: p0.Topic, Partition: p0.Partition, Before: 21})).(writer.TrimResult); r.Code != core.OK {
		t.Fatalf("trim: %+v", r)
	}
	for range 10 {
		w.produce(1)
	}
	r := w.addReader("c1")
	if res := w.fetch(r, Fetch{Offset: 20}); res.Code != core.OffsetOutOfRange || res.LogStart != 21 {
		t.Fatalf("below the log start: %+v", res)
	}
	if got := w.readAll(r, 21); len(got) != 19 {
		t.Fatalf("read %d records from the log start", len(got))
	}
}

// spoilCheckpoint has the one at gen know no producers, so that the record
// after it does not continue it.
func spoilCheckpoint(t *testing.T, s store.Store, gen uint64) {
	t.Helper()
	key := format.CheckpointKey(cg, gen)
	ck, err := format.DecodeCheckpoint(get(t, s, key))
	if err != nil {
		t.Fatal(err)
	}
	ck.Partitions[0].Producers = nil
	raw, err := format.EncodeCheckpoint(ck)
	if err != nil {
		t.Fatal(err)
	}
	overwrite(t, s, key, raw)
}

// A checkpoint the log does not continue costs the reader a replay, not the
// group.
func TestAReaderDropsACheckpointTheLogDoesNotContinue(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addCheckpointingWriter(8)
	for range 14 {
		w.produce(1)
	}
	spoilCheckpoint(t, s, 8)
	r := w.addReader("c1")
	if got := w.readAll(r, 0); len(got) != 14 {
		t.Fatalf("read %d records", len(got))
	}
	if a := w.d.Alerts(); len(a) != 1 || a[0].Code != core.AlertCorruptCheckpoint {
		t.Fatalf("alerts %v", a)
	}
}
