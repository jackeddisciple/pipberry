package reader

import (
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

const stride = 8

func prunable() Config { return Config{Cluster: "c1", Stride: stride} }

// A reader that looked away while the log grew and was pruned finds the
// record it wants next missing, and must not take that for the end.
func TestAReaderBehindThePruningCatchesUp(t *testing.T) {
	for behind := range 20 {
		w, s := memWorld(t, memory.Config{})
		w.addCheckpointingWriter(10)
		for range behind + 1 {
			w.produce(1)
		}
		r := w.addReaderWith(prunable())
		if got := w.readAll(r, 0); len(got) != behind+1 {
			t.Fatalf("read %d of %d", len(got), behind+1)
		}
		w.d.Advance(time.Minute)
		for range 60 {
			w.produce(1)
		}
		coretest.Prune(t, s, cg, stride, 40)
		res := w.fetch(r, Fetch{Offset: uint64(behind + 1), Mode: Fresh, MaxBytes: 1 << 20})
		w.check(res, uint64(behind+1))
		if res.HighWatermark != uint64(behind+61) || len(res.Records) != 60 {
			t.Fatalf("behind %d: read %d records, the log goes to %d", behind, len(res.Records), res.HighWatermark)
		}
		if a := w.d.Alerts(); len(a) != 0 {
			t.Fatalf("alerts %v", a)
		}
	}
}

func TestAColdStartOnAPrunedLogServesTheSame(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addCheckpointingWriter(8)
	for range 70 {
		w.produce(2)
	}
	before := w.readAll(w.addReaderWith(Config{Cluster: "c1", NoCheckpoints: true}), 0)
	if gone := coretest.Prune(t, s, cg, stride, 48); len(gone) < 30 {
		t.Fatalf("pruned %v", gone)
	}
	r := w.addReaderWith(prunable())
	if diff := cmp.Diff(before, w.readAll(r, 0)); diff != "" {
		t.Fatalf("records (-full +pruned):\n%s", diff)
	}
	w.produce(1)
	if res := w.fetch(r, Fetch{Offset: 140, Mode: Fresh}); len(res.Records) != 1 {
		t.Fatalf("it does not go on: %+v", res)
	}
}

// Each kept checkpoint has the whole log after it, so a bad one costs an
// older one and not the group.
func TestAReaderOfAPrunedLogFallsBackToAnOlderCheckpoint(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addCheckpointingWriter(16)
	for range 68 {
		w.produce(1)
	}
	coretest.Prune(t, s, cg, stride, 32)
	for _, gen := range []uint64{48, 64} {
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
	r := w.addReaderWith(prunable())
	if got := w.readAll(r, 0); len(got) != 68 {
		t.Fatalf("read %d records", len(got))
	}
	// The newest no longer links to the one before it and is passed over.
	if a := w.d.Alerts(); len(a) != 1 || a[0].Code != core.AlertCorruptCheckpoint {
		t.Fatalf("alerts %v", a)
	}
}

func TestAReaderOfAPrunableLogStopsAtAHole(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addCheckpointingWriter(16)
	for range 80 {
		w.produce(1)
	}
	coretest.Prune(t, s, cg, stride, 48)
	s.Delete(t.Context(), format.CheckpointKey(cg, 80))
	s.Delete(t.Context(), format.LogKey(cg, 70))
	r := w.addReaderWith(prunable())
	res := w.fetch(r, Fetch{Offset: 60, Mode: Fresh})
	if res.Code != core.Unavailable || !strings.Contains(res.Reason, "record 70 is missing although later ones exist") {
		t.Fatalf("got %+v", res)
	}
}

func TestMilestoneReadsRetryAndRefuse(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addCheckpointingWriter(16)
	w.produce(3)
	key := format.LogKey(cg, 8)
	s.Inject(memory.Rule{Op: store.OpGet, Key: key, Times: 2, Fault: memory.Fault{Reject: store.Throttled}})
	r := w.addReaderWith(prunable())
	if got := w.readAll(r, 0); len(got) != 3 {
		t.Fatalf("read %d records", len(got))
	}
	s.Inject(memory.Rule{Op: store.OpGet, Key: key, Fault: memory.Fault{Reject: store.Fatal}})
	if res := w.fetch(r, Fetch{Offset: 3, Mode: Fresh}); res.Code != core.Unavailable {
		t.Fatalf("got %+v", res)
	}
}
