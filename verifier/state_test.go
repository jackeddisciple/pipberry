package verifier

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

// watched records which keys are read, and can stop the audit after some.
type watched struct {
	Files
	mu   sync.Mutex
	got  []string
	stop func()
	at   int
}

func (w *watched) Get(ctx context.Context, key string, offset, size int64) ([]byte, error) {
	w.mu.Lock()
	w.got = append(w.got, key)
	if w.stop != nil && len(w.got) == w.at {
		w.stop()
	}
	w.mu.Unlock()
	return w.Files.Get(ctx, key, offset, size)
}

func (w *watched) read(part string) int {
	n := 0
	for _, key := range w.got {
		if strings.Contains(key, part) {
			n++
		}
	}
	return n
}

func stateAt(t *testing.T, path string) *State {
	t.Helper()
	s, err := OpenState(path, "here")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// upTo is the golden bucket when its chain was shorter.
func upTo(t *testing.T, gen uint64) Files {
	f := golden(t)
	for g := gen + 1; g <= 6; g++ {
		delete(f, wire.CommitName("orders.g0", g))
		delete(f, checkpointName("orders.g0", g))
	}
	delete(f, "cg/orders.g0/hint.json")
	return f
}

func TestAnAuditGoesOnWhereTheLastOneStopped(t *testing.T) {
	for gen := uint64(1); gen <= 6; gen++ {
		path := filepath.Join(t.TempDir(), "state.json")
		first := upTo(t, gen)
		if gen < 2 {
			for key := range first {
				if strings.HasPrefix(key, "groups/") {
					delete(first, key)
				}
			}
		}
		if r := Run(t.Context(), first, Options{State: stateAt(t, path)}); len(r.Findings) != 0 || !r.Complete {
			t.Fatalf("up to %d: %+v", gen, r)
		}
		w := &watched{Files: golden(t)}
		r := Run(t.Context(), w, Options{State: stateAt(t, path)})
		if len(r.Findings) != 0 || !r.Complete || r.Exit(true) != ExitOK {
			t.Errorf("from %d: %+v", gen, r)
		}
		if got, want := w.read("cg/orders.g0/log/"), int(6-gen)+1; got != want {
			t.Errorf("from %d: read %d records, want %d", gen, got, want)
		}
	}
}

func TestWhatChangedBehindTheSavedState(t *testing.T) {
	commit := func(gen uint64) string { return wire.CommitName("orders.g0", gen) }
	for name, c := range map[string]struct {
		breaks func(Files)
		want   []Code
	}{
		"the last record": {func(f Files) { f[commit(6)] = append(slices.Clone(f[commit(6)]), ' ') }, []Code{HashLink}},
		"a lost record":   {func(f Files) { delete(f, commit(3)) }, []Code{ChainGap}},
		"a shorter chain": {func(f Files) {
			for _, key := range []string{commit(5), commit(6), checkpointName("orders.g0", 6)} {
				delete(f, key)
			}
		}, []Code{ChainGap, HintAhead}},
		"no chain at all": {func(f Files) {
			for key := range f {
				if strings.HasPrefix(key, "cg/") || strings.HasPrefix(key, "groups/") {
					delete(f, key)
				}
			}
		}, []Code{ChainGap}},
		"no start": {func(f Files) { delete(f, commit(1)); delete(f, commit(2)) }, []Code{ChainGap}},
	} {
		path := filepath.Join(t.TempDir(), "state.json")
		Run(t.Context(), golden(t), Options{State: stateAt(t, path)})
		f := golden(t)
		c.breaks(f)
		for i := range 3 { // it stays wrong until someone looks into it
			if r := Run(t.Context(), f, Options{State: stateAt(t, path)}); !slices.Equal(codes(r), c.want) {
				t.Errorf("%s, audit %d: %+v", name, i, r.Findings)
			}
		}
	}
}

// Damage is found again by the next audit, not remembered as audited.
func TestBrokenGroupsAreNotSaved(t *testing.T) {
	for name, c := range map[string]struct {
		breaks func(Files)
		mode   Mode
		want   Code
	}{
		"record":          {func(f Files) { f[wire.CommitName("orders.g0", 4)] = []byte("{}") }, Standard, ObjectFormat},
		"missing segment": {func(f Files) { delete(f, goldenSegment) }, Standard, SegmentMissing},
		"damaged segment": {func(f Files) { f[goldenSegment][120] ^= 1 }, Deep, SegmentBytes},
	} {
		path := filepath.Join(t.TempDir(), "state.json")
		f := golden(t)
		c.breaks(f)
		for i := range 3 {
			if r := Run(t.Context(), f, Options{State: stateAt(t, path), Mode: c.mode}); !slices.Contains(codes(r), c.want) {
				t.Errorf("%s, audit %d: %+v", name, i, r.Findings)
			}
		}
	}
}

func TestAnInterruptedAuditLosesNothing(t *testing.T) {
	for at := 1; at < 14; at++ {
		path := filepath.Join(t.TempDir(), "state.json")
		ctx, cancel := context.WithCancel(t.Context())
		w := &watched{Files: golden(t), stop: cancel, at: at}
		if r := Run(ctx, w, Options{State: stateAt(t, path), Parallel: 1, Mode: Deep}); r.Complete || r.Exit(false) != ExitIncomplete {
			t.Fatalf("stopped after %d reads: %+v", at, r)
		}
		if r := Run(t.Context(), golden(t), Options{State: stateAt(t, path)}); !r.Complete || len(r.Findings) != 0 {
			t.Errorf("resumed after %d reads: %+v", at, r)
		}
	}
}

func TestSegmentsAreReadOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	for i, want := range []int{1, 0} {
		w := &watched{Files: golden(t)}
		r := Run(t.Context(), w, Options{State: stateAt(t, path), Mode: Deep})
		if got := w.read("seg/"); got != want || len(r.Findings) != 0 {
			t.Errorf("audit %d read %d segments: %+v", i, got, r.Findings)
		}
		if n := w.read("/log/"); n < 6 {
			t.Errorf("a deep audit has to know every reference and read %d records", n)
		}
	}
}

func TestAStateFileBelongsToOneTarget(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	Run(t.Context(), golden(t), Options{State: stateAt(t, path)})
	if _, err := OpenState(path, "elsewhere"); err == nil {
		t.Error("the state of another target was accepted")
	}
	other := golden(t)
	for _, key := range []string{"cluster.json"} {
		other[key] = []byte(strings.Replace(string(other[key]), "c-golden", "c-other", 1))
	}
	if r := Run(t.Context(), other, Options{State: stateAt(t, path)}); r.Complete || !strings.Contains(r.Reason, "c-golden") {
		t.Errorf("another cluster at the same target: %+v", r)
	}
	if err := os.WriteFile(path, []byte(`{"format":1,"tar`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenState(path, "here"); err == nil {
		t.Error("half a file was accepted")
	}
}

func TestSavedStateRestoresExactly(t *testing.T) {
	h := fullHistory()
	whole := newRun().all(h.recs)
	for cut := 1; cut < len(h.recs); cut++ {
		r := newRun()
		r.restore(newRun().all(h.recs[:cut]).save())
		for i, c := range h.recs[cut:] {
			r.apply(uint64(cut+i+1), sumOf(uint64(cut+i+1)), c)
		}
		r.checkpoint(9, sumOf(100), checkpointOf(whole, 0))
		r.expect(t)
	}
}
