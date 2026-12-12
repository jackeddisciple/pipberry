package memory

import (
	"slices"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func newWith(p Profile, seed uint64) (*Store, *env.Manual) {
	clock := env.NewManual(seed)
	return New(Config{Profile: p, Clock: clock, Seed: seed}), clock
}

func listed(s *Store, prefix string) []string {
	return s.List(ctx, store.ListRequest{Prefix: prefix}).Keys()
}

func TestProfileNamesRoundTrip(t *testing.T) {
	want := []string{"s3-strong", "list-lag", "stale-get", "nonatomic-create", "quorum-skip"}
	var got []string
	for _, p := range Profiles() {
		got = append(got, p.String())
		q, err := ParseProfile(p.String())
		if err != nil || q != p {
			t.Fatalf("ParseProfile(%q) = %v, %v", p, q, err)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("profiles %v", got)
	}
	if _, err := ParseProfile("eventual"); err == nil {
		t.Fatal("unknown profile accepted")
	}
	for _, p := range Profiles() {
		if p.Broken() != (p == StaleGet || p == NonatomicCreate || p == QuorumSkip) {
			t.Errorf("%v.Broken() = %v", p, p.Broken())
		}
	}
}

func TestListLagDelaysListingButNotReads(t *testing.T) {
	s, clock := newWith(ListLag, 7)
	put(s, "p/k", "v", store.IfAbsent())
	if len(listed(s, "p/")) != 0 {
		t.Fatal("new key listed immediately")
	}
	if g := s.Get(ctx, store.GetRequest{Key: "p/k"}); g.Outcome != store.OK {
		t.Fatalf("get is strong under list-lag: %v", g)
	}
	clock.Advance(s.ConvergeAfter())
	if !slices.Equal(listed(s, "p/"), []string{"p/k"}) {
		t.Fatal("key never listed")
	}
	s.Delete(ctx, "p/k")
	if !slices.Equal(listed(s, "p/"), []string{"p/k"}) {
		t.Fatal("deleted key vanished from the list immediately")
	}
	if g := s.Get(ctx, store.GetRequest{Key: "p/k"}); g.Outcome != store.NotFound {
		t.Fatalf("get after delete: %v", g)
	}
	if r := put(s, "p/k", "again", store.IfAbsent()); r.Outcome != store.OK {
		t.Fatalf("recreate over a listed tombstone: %v", r)
	}
	clock.Advance(s.ConvergeAfter())
	if !slices.Equal(listed(s, "p/"), []string{"p/k"}) {
		t.Fatal("recreated key not listed")
	}
	s.Delete(ctx, "p/k")
	clock.Advance(s.ConvergeAfter())
	if len(listed(s, "p/")) != 0 || len(s.entries) != 0 || len(s.index) != 0 {
		t.Fatalf("tombstone never purged: %v %v", listed(s, "p/"), s.index)
	}
}

func TestStaleGetHidesRecentCreatesFromReadsOnly(t *testing.T) {
	s, clock := newWith(StaleGet, 3)
	put(s, "k", "v1", store.IfAbsent())
	if g := s.Get(ctx, store.GetRequest{Key: "k"}); g.Outcome != store.NotFound {
		t.Fatalf("fresh create visible: %v", g)
	}
	if h := s.Head(ctx, "k"); h.Outcome != store.NotFound {
		t.Fatalf("fresh create visible to head: %v", h)
	}
	if r := put(s, "k", "v2", store.IfAbsent()); r.Outcome != store.PreconditionFailed {
		t.Fatalf("create-if-absent must still hold: %v", r)
	}
	if !slices.Equal(listed(s, ""), []string{"k"}) {
		t.Fatal("list is strong under stale-get")
	}
	clock.Advance(s.ConvergeAfter())
	if g := s.Get(ctx, store.GetRequest{Key: "k"}); string(g.Body) != "v1" {
		t.Fatalf("create never became visible: %v", g)
	}
	put(s, "k", "v3", store.Unconditional())
	if g := s.Get(ctx, store.GetRequest{Key: "k"}); string(g.Body) != "v3" {
		t.Fatalf("overwrite should be visible at once: %v %q", g, g.Body)
	}
}

func TestNonatomicCreateLetsConcurrentCreatesBothWin(t *testing.T) {
	s, clock := newWith(NonatomicCreate, 5)
	a := put(s, "k", "a", store.IfAbsent())
	b := put(s, "k", "b", store.IfAbsent())
	if a.Outcome != store.OK || b.Outcome != store.OK {
		t.Fatalf("racing creates: %v, %v", a, b)
	}
	if string(s.Snapshot()["k"]) != "b" {
		t.Fatal("last racing create should win the bytes")
	}
	clock.Advance(s.ConvergeAfter())
	if r := put(s, "k", "c", store.IfAbsent()); r.Outcome != store.PreconditionFailed {
		t.Fatalf("create long after the first: %v", r)
	}
	if r := put(s, "k", "d", store.IfMatch(`"stale"`)); r.Outcome != store.PreconditionFailed {
		t.Fatalf("if-match is unaffected: %v", r)
	}
}

func TestQuorumSkipIgnoresPreconditionsOnlyWhileDegraded(t *testing.T) {
	s, _ := newWith(QuorumSkip, 9)
	put(s, "k", "v1", store.IfAbsent())
	if r := put(s, "k", "v2", store.IfAbsent()); r.Outcome != store.PreconditionFailed {
		t.Fatalf("healthy: %v", r)
	}
	s.SetDegraded(true)
	for _, r := range []store.Result{
		put(s, "k", "v2", store.IfAbsent()),
		put(s, "k", "v3", store.IfMatch(`"stale"`)),
		put(s, "absent", "x", store.IfMatch(`"stale"`)),
	} {
		if r.Outcome != store.OK {
			t.Fatalf("degraded quorum-skip should skip preconditions: %v", r)
		}
	}
	s.SetDegraded(false)
	if r := put(s, "k", "v4", store.IfAbsent()); r.Outcome != store.PreconditionFailed {
		t.Fatalf("healed: %v", r)
	}
}

func TestCorrectProfilesKeepPreconditionsWhileDegraded(t *testing.T) {
	for _, p := range []Profile{S3Strong, ListLag, StaleGet} {
		s, _ := newWith(p, 1)
		put(s, "k", "v1", store.IfAbsent())
		s.SetDegraded(true)
		if r := put(s, "k", "v2", store.IfAbsent()); r.Outcome != store.PreconditionFailed {
			t.Errorf("%v degraded: %v", p, r)
		}
		if r := put(s, "k", "v2", store.IfMatch(`"stale"`)); r.Outcome != store.PreconditionFailed {
			t.Errorf("%v degraded if-match: %v", p, r)
		}
	}
}

// Lags come from the seed and the call sequence alone.
func TestSameSeedSameLags(t *testing.T) {
	trace := func(seed uint64) []string {
		s, clock := newWith(ListLag, seed)
		var out []string
		for i := range 40 {
			put(s, "k/"+string(rune('a'+i%26))+string(rune('a'+i/26)), "v", store.IfAbsent())
			clock.Advance(97 * time.Millisecond)
			out = append(out, listed(s, "k/")...)
			out = append(out, "|")
		}
		return out
	}
	if !slices.Equal(trace(11), trace(11)) {
		t.Fatal("same seed, different listings")
	}
	if slices.Equal(trace(11), trace(12)) {
		t.Fatal("different seeds gave identical lags")
	}
}

func TestConfigDefaults(t *testing.T) {
	s := New(Config{})
	if s.cfg.MaxLag != DefaultMaxLag || s.cfg.RaceWindow != DefaultRaceWindow || s.ConvergeAfter() != DefaultMaxLag+DefaultRaceWindow {
		t.Fatalf("defaults %+v", s.cfg)
	}
	if r := put(s, "k", "v", store.IfAbsent()); r.Outcome != store.OK {
		t.Fatalf("real clock store: %v", r)
	}
}
