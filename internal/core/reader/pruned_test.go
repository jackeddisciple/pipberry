package reader

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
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

// While the reader starts over it knows nothing, so what it has to answer
// waits: a poll whose time is up, and a block that arrives.
func TestNothingIsAnsweredWhileTheLogIsReadAgain(t *testing.T) {
	for name, tc := range map[string]struct {
		offset  uint64
		bytes   int
		records int
	}{"a poll": {20, 1, 1}, "a block": {3, 1, 1}, "many blocks": {3, 1 << 20, 77}} {
		t.Run(name, func(t *testing.T) {
			offset := tc.offset
			w, s := memWorld(t, memory.Config{})
			w.addCheckpointingWriter(10)
			for range 20 {
				w.produce(1)
			}
			cfg := prunable()
			cfg.Cache = NewLRU(0)
			r := w.addReaderWith(cfg)
			w.fetch(r, Fetch{Offset: 19, Mode: Fresh})
			now := w.clock.Now()
			s.Inject(memory.Rule{Op: store.OpGet, Prefix: "seg/", Until: now + time.Second, Fault: memory.Fault{Reject: store.Throttled}})
			ref := w.d.Call(r, Fetch{Topic: p0.Topic, Offset: offset, Mode: Fresh, MaxBytes: tc.bytes, MaxWait: time.Second})
			w.d.Advance(50 * time.Millisecond)
			b := s.Snapshot()
			full, fs := memWorld(t, memory.Config{})
			full.addCheckpointingWriter(10)
			for range 80 {
				full.produce(1)
			}
			coretest.Prune(t, fs, cg, stride, 60)
			w.sent = full.sent
			for key := range b {
				if strings.HasPrefix(key, "cg/") {
					s.Delete(t.Context(), key)
				}
			}
			for key, raw := range fs.Snapshot() {
				s.Put(t.Context(), store.PutRequest{Key: key, Body: raw, Cond: store.Unconditional()})
			}
			s.Inject(memory.Rule{Op: store.OpList, Prefix: "cg/" + cg + "/ckpt/", Until: now + 10*time.Second, Fault: memory.Fault{Reject: store.Throttled}})
			res := w.await(ref).(Result)
			if res.Code != core.OK || res.HighWatermark != 80 || res.Epoch != 1 || len(res.Records) != tc.records {
				t.Fatalf("got %+v", res)
			}
			w.check(res, offset)
		})
	}
}

// Two records landed between the read of one and that of its milestone, so
// nothing was pruned and there is no need to start over.
func TestAMilestoneThatCameInBetweenChangesNothing(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addCheckpointingWriter(1 << 20)
	for range 7 {
		w.produce(1)
	}
	b := s.Snapshot()
	for gen := uint64(7); gen <= 8; gen++ {
		s.Delete(t.Context(), format.LogKey(cg, gen))
	}
	lists := 0
	w.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		switch e := eff.(type) {
		case core.StoreList:
			if strings.HasSuffix(e.Prefix, "/ckpt/") {
				lists++
			}
		case core.StoreGet:
			if e.Key == format.LogKey(cg, 8) {
				for gen := uint64(7); gen <= 8; gen++ {
					s.Put(t.Context(), store.PutRequest{Key: format.LogKey(cg, gen), Body: b[format.LogKey(cg, gen)]})
				}
			}
		}
		return store.Result{}, false
	}
	r := w.addReaderWith(prunable())
	if got := w.readAll(r, 0); len(got) != 7 || lists != 1 {
		t.Fatalf("read %d records with %d looks for checkpoints", len(got), lists)
	}
}

// A takeover that arrived late sits in the pruned slot this reader wants next.
func TestAReaderDoesNotFollowALateTakeover(t *testing.T) {
	for behind := uint64(1); behind <= 20; behind++ {
		w, s := memWorld(t, memory.Config{})
		w.addCheckpointingWriter(10)
		st := chain.New(producer.Config{})
		for gen := uint64(1); gen <= behind; gen++ {
			if gen > 1 {
				w.produce(1)
			}
		}
		r := w.addReaderWith(prunable())
		w.fetch(r, Fetch{Offset: 0, Mode: Fresh})
		w.produce(60)
		for range 60 {
			w.produce(1)
		}
		for gen := uint64(1); gen <= behind; gen++ {
			if _, err := st.ApplyBytes(get(t, s, format.LogKey(cg, gen))); err != nil {
				t.Fatal(err)
			}
		}
		if !slices.Contains(coretest.Prune(t, s, cg, stride, 40), behind+1) {
			continue
		}
		coretest.Zombie(t, s, st, "agent-z")
		res := w.fetch(r, Fetch{Offset: behind - 1, Mode: Fresh, MaxBytes: 1 << 20})
		w.check(res, behind-1)
		if res.HighWatermark != behind+119 {
			t.Fatalf("behind %d: %+v", behind, res)
		}
		if a := w.d.Alerts(); len(a) != 0 {
			t.Fatalf("alerts %v", a)
		}
	}
}
