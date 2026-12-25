package bench

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func TestAHistoryEndsBeforeTheNextCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		commits, every uint64
		stride         format.Stride
	}{{250, 100, 0}, {450, 100, 16}, {10, 40, 0}, {1200, 1000, 0}} {
		t.Run(fmt.Sprint(tc), func(t *testing.T) {
			h, err := write(t.Context(), tc.commits, tc.every, tc.stride)
			if err != nil {
				t.Fatal(err)
			}
			newest, records := uint64(0), uint64(0)
			for key := range h.objects {
				if _, gen, err := format.ParseCheckpointKey(key); err == nil {
					newest = max(newest, gen)
				}
				if _, _, err := format.ParseLogKey(key); err == nil {
					records++
				}
			}
			if h.head < tc.commits || h.head-newest != tc.every-1 || h.objects[format.LogKey(firstGroup, h.head)] == nil {
				t.Fatalf("head %d, newest checkpoint %d", h.head, newest)
			}
			if pruned := records < h.head; pruned != (tc.stride != 0) {
				t.Fatalf("%d records up to %d", records, h.head)
			}

			// What an agent adds is gone again, and what it replaced is back.
			ctx, m := t.Context(), memory.New(memory.Config{})
			if err := h.upload(ctx, m); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{format.LogKey(firstGroup, h.head+1), format.CheckpointKey(firstGroup, h.head+1), format.HintKey(firstGroup)} {
				if r := m.Put(ctx, store.PutRequest{Key: key, Body: []byte("new"), Cond: store.Unconditional()}); r.Outcome != store.OK {
					t.Fatal(r)
				}
			}
			if err := h.restore(ctx, m); err != nil {
				t.Fatal(err)
			}
			if got := m.Snapshot(); !maps.EqualFunc(got, h.objects, func(a, b []byte) bool { return string(a) == string(b) }) {
				t.Fatalf("%d objects, want the %d from before", len(got), len(h.objects))
			}
			if err := Remove(ctx, m, 0); err != nil || len(m.Snapshot()) != 0 {
				t.Fatalf("%d objects are left: %v", len(m.Snapshot()), err)
			}
		})
	}
}

// moody leaves the first deletes of every key without an answer, and the
// first listings.
type moody struct {
	store.Store
	silent int
	mu     sync.Mutex
	asked  map[string]int
}

func (m *moody) quiet(what string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.asked[what]++
	return m.asked[what] <= m.silent
}

func (m *moody) Delete(ctx context.Context, key string) store.Result {
	if m.quiet(key) {
		return store.Result{Outcome: store.Ambiguous}
	}
	return m.Store.Delete(ctx, key)
}

func (m *moody) List(ctx context.Context, req store.ListRequest) store.Result {
	if m.quiet("list") {
		return store.Result{Outcome: store.Ambiguous}
	}
	return m.Store.List(ctx, req)
}

// A log on a store far away has thousands of objects. One lost answer must
// not cost the run that wrote them.
func TestRemoveAsksAgain(t *testing.T) {
	for _, tc := range []struct{ silent, left int }{{1, 0}, {1000, 40}} {
		ctx, m := t.Context(), memory.New(memory.Config{})
		for i := range 40 {
			if r := m.Put(ctx, store.PutRequest{Key: fmt.Sprintf("log/%d", i), Body: []byte("x")}); r.Outcome != store.OK {
				t.Fatal(r)
			}
		}
		err := Remove(ctx, &moody{Store: m, silent: tc.silent, asked: map[string]int{}}, 0)
		if left := len(m.Snapshot()); left != tc.left || (err == nil) != (left == 0) {
			t.Errorf("%d silent answers to each question leave %d objects, %v", tc.silent, left, err)
		}
	}
}

// slow gets another object once everything was listed.
type slow struct {
	store.Store
	once sync.Once
}

func (s *slow) Delete(ctx context.Context, key string) store.Result {
	s.once.Do(func() { s.Put(ctx, store.PutRequest{Key: "hint.json", Body: []byte("x")}) })
	return s.Store.Delete(ctx, key)
}

func TestRemoveFindsWhatArrivesLate(t *testing.T) {
	ctx, m := t.Context(), memory.New(memory.Config{})
	if r := m.Put(ctx, store.PutRequest{Key: "log/1", Body: []byte("x")}); r.Outcome != store.OK {
		t.Fatal(r)
	}
	if err := Remove(ctx, &slow{Store: m}, time.Millisecond); err != nil || len(m.Snapshot()) != 0 {
		t.Fatalf("%v, left %v", err, m.Snapshot())
	}
}
