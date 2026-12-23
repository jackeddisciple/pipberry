package main

import (
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/tools/internal/bucket"
)

func TestOrphansAndTrimsAreAllThatGoes(t *testing.T) {
	spec := bucket.Spec{Groups: 2, Commits: 40, Value: 16, CheckpointEvery: 5, Stride: 8, Trimmed: 50}
	objects, err := spec.Fill(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := orphan(objects, spec, 10); err != nil {
		t.Fatal(err)
	}
	m := memory.New(memory.Config{})
	for key, body := range objects {
		if r := m.Put(t.Context(), store.PutRequest{Key: key, Body: body, Cond: store.IfAbsent()}); r.Outcome != store.OK {
			t.Fatal(key, r)
		}
	}
	for _, tc := range []struct {
		name, prefix string
		do           collection
		gone         int
	}{{"segments", "seg/", segments, 40 + 8}, {"old records", "cg/", records, 0}} {
		before := m.Snapshot()
		if _, err := tc.do(t.Context(), m, spec.Stride); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		gone, after := 0, m.Snapshot()
		for key := range before {
			if _, ok := after[key]; !ok {
				if gone++; !strings.HasPrefix(key, tc.prefix) {
					t.Errorf("%s: %s is gone", tc.name, key)
				}
			}
		}
		if gone == 0 || tc.gone > 0 && gone != tc.gone {
			t.Errorf("%s: %d are gone", tc.name, gone)
		}
	}
	if _, ok := m.Snapshot()[format.LogKey("orders.g0", 1)]; !ok {
		t.Error("genesis is gone")
	}
}

func TestOnlyLocalEndpoints(t *testing.T) {
	for _, endpoint := range []string{"https://s3.us-east-1.amazonaws.com", "https://x.r2.cloudflarestorage.com", ""} {
		if err := run(t.Context(), []string{"-endpoint", endpoint, "-groups", "1", "-commits", "1", "-runs", "1", "-rounds", "1"}); err == nil || !strings.Contains(err.Error(), "refusing") {
			t.Errorf("%q: %v", endpoint, err)
		}
	}
}
