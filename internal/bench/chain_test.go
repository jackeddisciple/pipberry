package bench

import (
	"fmt"
	"maps"
	"testing"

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
			if err := Remove(ctx, m); err != nil || len(m.Snapshot()) != 0 {
				t.Fatalf("%d objects are left: %v", len(m.Snapshot()), err)
			}
		})
	}
}
