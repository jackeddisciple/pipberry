package reader

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func (w *world) rest(node string, idle time.Duration) int {
	w.t.Helper()
	n := w.await(w.d.Call(node, Rest{Idle: idle})).(Rested).Appends
	if r := w.readers[node]; n > 0 && (len(r.index) > 0 || r.st.Head() > 0 || r.synced) {
		w.t.Fatalf("it let go of %d appends and still knows %d partitions up to record %d", n, len(r.index), r.st.Head())
	}
	return n
}

// Whoever asks a reader that rested gets what was there before and what came
// since, even if the log was pruned past all it knew.
func TestAReaderThatRestedServesTheSame(t *testing.T) {
	for name, tc := range map[string]struct {
		inline int
		cfg    Config
		prune  uint64
	}{
		"segments":       {cfg: Config{Cluster: "c1"}},
		"inline":         {cfg: Config{Cluster: "c1"}, inline: format.MaxInline},
		"no checkpoints": {cfg: Config{Cluster: "c1", NoCheckpoints: true}},
		"pruned":         {cfg: prunable(), prune: 64},
	} {
		t.Run(name, func(t *testing.T) {
			w, s := memWorld(t, memory.Config{})
			w.inline = tc.inline
			w.addCheckpointingWriter(8)
			for range 30 {
				w.produce(2)
			}
			r := w.addReaderWith(tc.cfg)
			before := w.readAll(r, 0)
			w.d.Advance(time.Minute)
			if n := w.rest(r, time.Minute); n != 30 {
				t.Fatalf("it let go of %d appends, want 30", n)
			}
			if n := w.rest(r, 0); n != 0 {
				t.Fatalf("it let go of %d appends twice", n)
			}
			used := s.Usage()
			for range 45 {
				w.produce(2)
			}
			if tc.prune > 0 {
				coretest.Prune(t, s, cg, stride, tc.prune)
			}
			w.d.Advance(time.Hour)
			if n := s.Usage().Sub(used).List; n != 0 {
				t.Fatalf("it listed %d times while it rested", n)
			}
			if res := w.fetch(r, Fetch{Offset: 149, Mode: Cached}); len(res.Records) != 1 || res.HighWatermark != 150 {
				t.Fatalf("the newest record: %+v", res)
			}
			after := w.readAll(r, 0)
			if len(after) != 150 {
				t.Fatalf("read %d of 150 records", len(after))
			}
			if diff := cmp.Diff(before, after[:60]); diff != "" {
				t.Fatalf("records (-before +after):\n%s", diff)
			}
			if a := w.d.Alerts(); len(a) != 0 {
				t.Fatalf("alerts %v", a)
			}
		})
	}
}

func TestAReaderRestsOnlyWhenNobodyHasAskedForAWhile(t *testing.T) {
	for name, ask := range map[string]any{
		"a fetch":                       Fetch{Topic: "orders", Mode: Fresh},
		"how far the log is":            Reach{Ref: p0, Offset: 1},
		"what a retention policy trims": Retain{Ms: 3_600_000, Bytes: 1 << 40},
	} {
		t.Run(name, func(t *testing.T) {
			w, _ := memWorld(t, memory.Config{})
			w.addWriter()
			w.produce(1)
			r := w.addReader("c1")
			if n := w.rest(r, 0); n != 0 {
				t.Fatalf("a new reader let go of %d appends", n)
			}
			for range 3 {
				w.await(w.d.Call(r, ask))
				w.d.Advance(59 * time.Second)
				if n := w.rest(r, time.Minute); n != 0 {
					t.Fatal("it rests although it was asked 59 seconds ago")
				}
			}
			// Hearing of an append is not being asked.
			w.await(w.d.Call(r, Acked{Ref: p0, Next: 1}))
			w.d.Advance(time.Second)
			if n := w.rest(r, time.Minute); n != 1 {
				t.Fatalf("it let go of %d appends after a minute, want 1", n)
			}
		})
	}
}

func TestAReaderAtWorkDoesNotRest(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(1)
	w.produce(1)
	r := w.addReader("c1")
	starting, rest := w.d.Call(r, Reach{Ref: p0, Offset: 2}), w.d.Call(r, Rest{})
	if res, n := w.await(starting).(Result), w.await(rest).(Rested).Appends; n != 0 || res.Code != core.OK {
		t.Fatalf("starting: let go of %d, answered %+v", n, res)
	}
	poll := w.d.Call(r, Fetch{Topic: "orders", Offset: 2, MaxWait: 20 * time.Second})
	w.d.Advance(10 * time.Second)
	if n := w.rest(r, 0); n != 0 {
		t.Fatalf("somebody waits for records: let go of %d", n)
	}
	w.produce(1)
	if res := w.await(poll).(Result); len(res.Records) != 1 {
		t.Fatalf("the poll got %+v", res)
	}
	if n := w.rest(r, 0); n != 0 {
		t.Fatalf("it is about to look for more: let go of %d", n)
	}
	w.d.Advance(5 * time.Second)
	if n := w.rest(r, 0); n != 3 {
		t.Fatalf("let go of %d appends, want 3", n)
	}
	// The time the poll might have waited is up only now.
	before := s.Usage()
	w.d.Advance(time.Minute)
	if used := s.Usage().Sub(before); used.Get+used.List != 0 {
		t.Fatalf("a resting reader sent %v", used)
	}
	if got := w.readAll(r, 0); len(got) != 3 {
		t.Fatalf("read %d of 3 records", len(got))
	}
	w.produce(1)
	s.Inject(memory.Rule{Op: store.OpGet, Prefix: "seg/", Times: 9, Fault: memory.Fault{Reject: store.Throttled}})
	slow := w.d.Call(r, Fetch{Topic: "orders", Offset: 3, Mode: Fresh})
	w.d.Advance(3 * time.Second)
	if n := w.rest(r, 0); n != 0 {
		t.Fatalf("the store takes its time with a block: let go of %d", n)
	}
	if res := w.await(slow).(Result); len(res.Records) != 1 {
		t.Fatalf("the slow fetch got %+v", res)
	}
}

// A start that failed half way leaves something behind too.
func TestAReaderRestsAfterAStartThatFailed(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	for range 6 {
		w.produce(1)
	}
	s.Inject(memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, 5), Times: 1, Fault: memory.Fault{Reject: store.Fatal}})
	r := w.addReaderWith(Config{Cluster: "c1", Parallel: 1})
	if res := w.await(w.d.Call(r, Reach{Ref: p0, Offset: 6})).(Result); res.Code != core.Unavailable {
		t.Fatalf("got %+v", res)
	}
	w.d.Advance(time.Minute)
	if n := w.rest(r, time.Minute); n != 3 {
		t.Fatalf("it let go of %d appends, want the 3 before the refusal", n)
	}
	if got := w.readAll(r, 0); len(got) != 6 {
		t.Fatalf("read %d of 6 records", len(got))
	}
}

// What a reader learned about a bad checkpoint does not outlast its rest. Once
// the log is trimmed past that one, those after it are good again.
func TestAReaderThatRestedStartsFromTheNewestCheckpoint(t *testing.T) {
	for name, cfg := range map[string]Config{"kept for good": {Cluster: "c1"}, "prunable": prunable()} {
		t.Run(name, func(t *testing.T) {
			w, s := memWorld(t, memory.Config{})
			w.addCheckpointingWriter(16)
			for range 33 {
				w.produce(1)
			}
			spoilCheckpoint(t, s, 32)
			r := w.addReaderWith(cfg)
			if got := w.readAll(r, 0); len(got) != 33 || len(w.d.Alerts()) != 1 {
				t.Fatalf("read %d of 33 records, alerts %v", len(got), w.d.Alerts())
			}
			for range 60 {
				w.produce(1)
			}
			w.trim(70)
			for range 20 {
				w.produce(1)
			}
			w.d.Advance(time.Minute)
			if n := w.rest(r, time.Minute); n == 0 {
				t.Fatal("it did not rest")
			}
			// Nobody who starts from a good checkpoint needs this record.
			s.Delete(t.Context(), format.LogKey(cg, 35))
			if got := w.readAll(r, 70); len(got) != 43 || len(w.d.Alerts()) != 1 {
				t.Fatalf("read %d of 43 records, alerts %v", len(got), w.d.Alerts())
			}
		})
	}
}

// A reader that found the log broken says so for good.
func TestAHaltedReaderDoesNotRest(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(1)
	r := w.addReader("c1")
	w.readAll(r, 0)
	overwrite(t, s, format.LogKey(cg, 3), []byte("{}"))
	broken := w.fetch(r, Fetch{Offset: 1, Mode: Fresh})
	if broken.Code != core.Unavailable {
		t.Fatalf("got %+v", broken)
	}
	w.d.Advance(time.Hour)
	if n := w.rest(r, 0); n != 0 {
		t.Fatalf("it let go of %d appends", n)
	}
	if res := w.fetch(r, Fetch{Offset: 1, Mode: Fresh}); res.Code != broken.Code || res.Reason != broken.Reason {
		t.Fatalf("%+v, and later %+v", broken, res)
	}
}

func TestBuggifyReaderRestForgetsTheLogBeforeEachRequest(t *testing.T) {
	for _, on := range []bool{false, true} {
		w, s := memWorld(t, memory.Config{})
		w.addWriter()
		w.produce(2)
		r := w.addReader("c1")
		w.clock.SetBuggify(env.SiteReaderRest, on)
		poll := w.d.Call(r, Fetch{Topic: "orders", Offset: 2, MaxWait: 20 * time.Second})
		w.d.Advance(time.Second)
		before := s.Usage().List
		for range 3 {
			w.check(w.fetch(r, Fetch{Mode: Fresh}), 0)
		}
		if got, want := s.Usage().List-before, map[bool]uint64{true: 3}[on]; got < want || !on && got > 0 {
			t.Fatalf("on %v: 3 fetches listed the log %d times", on, got)
		}
		w.produce(1)
		if res := w.await(poll).(Result); len(res.Records) != 1 {
			t.Fatalf("on %v: the poll that waited through it got %+v", on, res)
		}
	}
}
