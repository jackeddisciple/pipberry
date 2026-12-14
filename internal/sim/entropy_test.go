package sim

import (
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
)

func draws(s *Stream, n int) []uint64 {
	out := make([]uint64, n)
	for i := range out {
		out[i] = s.Uint64()
	}
	return out
}

func equal(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// The published splitmix64 outputs for state 0.
func TestSplitmix64MatchesTheReferenceOutputs(t *testing.T) {
	s := &Stream{}
	want := []uint64{0xe220a8397b1dcdaf, 0x6e789e6aa1b965f4, 0x06c45d188009454f, 0xf88bb8a8724c81ec}
	if got := draws(s, len(want)); !equal(got, want) {
		t.Fatalf("got %#x, want %#x", got, want)
	}
}

func TestStreamsDependOnSeedAndNameOnly(t *testing.T) {
	a := draws(NewEntropy(7).Stream("store/latency"), 32)
	b := draws(NewEntropy(7).Stream("store/latency"), 32)
	if !equal(a, b) {
		t.Fatal("same seed and name gave different draws")
	}
	if equal(a, draws(NewEntropy(8).Stream("store/latency"), 32)) {
		t.Fatal("another seed gave the same draws")
	}
	if equal(a, draws(NewEntropy(7).Stream("store/faults"), 32)) {
		t.Fatal("another name gave the same draws")
	}
}

func TestAddingAStreamLeavesOthersUnchanged(t *testing.T) {
	base := NewEntropy(42)
	want := draws(base.Stream("agent-2/rand"), 64)

	busy := NewEntropy(42)
	for _, name := range []string{"net/client-3", "faults/process", "store/latency"} {
		draws(busy.Stream(name), 1000)
	}
	got := draws(busy.Stream("agent-2/rand"), 64)
	if !equal(got, want) {
		t.Fatal("drawing from other streams shifted agent-2/rand")
	}
}

func TestStreamIsSharedByName(t *testing.T) {
	e := NewEntropy(1)
	first := e.Stream("x").Uint64()
	second := e.Stream("x").Uint64()
	ref := NewEntropy(1).Stream("x")
	if first != ref.Uint64() || second != ref.Uint64() {
		t.Fatal("a second Stream call did not continue the first")
	}
	if got := e.Names(); len(got) != 1 || got[0] != "x" {
		t.Fatalf("names %v", got)
	}
}

func TestChildStreamsAreNamedUnderTheirParent(t *testing.T) {
	e := NewEntropy(3)
	c := e.Stream("agent-a").Child("writer")
	if c.Name() != "agent-a/writer" {
		t.Fatalf("name %q", c.Name())
	}
	if !equal(draws(c, 8), draws(NewEntropy(3).Stream("agent-a/writer"), 8)) {
		t.Fatal("child differs from the stream of the same full name")
	}
}

func TestBoundedDrawsStayInRange(t *testing.T) {
	s := NewEntropy(9).Stream("t")
	seen := map[int]bool{}
	for range 10000 {
		n := s.IntN(7)
		if n < 0 || n >= 7 {
			t.Fatalf("IntN(7) = %d", n)
		}
		seen[n] = true
		d := s.Between(3*time.Millisecond, 5*time.Millisecond)
		if d < 3*time.Millisecond || d > 5*time.Millisecond {
			t.Fatalf("Between = %v", d)
		}
	}
	if len(seen) != 7 {
		t.Fatalf("IntN(7) hit only %d values", len(seen))
	}
	if s.Between(time.Second, time.Second) != time.Second {
		t.Fatal("empty range")
	}
}

func TestHitFollowsItsProbability(t *testing.T) {
	s := NewEntropy(11).Stream("t")
	hits := 0
	for range 100000 {
		if s.Hit(Percent(10)) {
			hits++
		}
		if s.Hit(0) {
			t.Fatal("a zero probability hit")
		}
		if !s.Hit(Certain) {
			t.Fatal("a certain probability missed")
		}
	}
	if hits < 9000 || hits > 11000 {
		t.Fatalf("10%% hit %d times in 100000", hits)
	}
}

func TestDecisionsRecordWhatChangedBehavior(t *testing.T) {
	e := NewEntropy(5)
	e.RecordDecisions(true)
	s := e.Stream("store/faults")
	fired := 0
	for range 100 {
		if s.Decide("store.lost_reply", Percent(30)) {
			fired++
		}
	}
	d := s.Choose("store.delay", time.Millisecond, time.Second)
	log := e.Decisions()
	if len(log) != fired+1 || e.DecisionCount() != uint64(fired+1) {
		t.Fatalf("%d decisions, %d fired", len(log), fired)
	}
	for i, dec := range log[:fired] {
		if dec.Seq != uint64(i+1) || dec.Site != "store.lost_reply" || dec.Value != 1 {
			t.Fatalf("decision %d: %+v", i, dec)
		}
	}
	if last := log[fired]; last.Site != "store.delay" || time.Duration(last.Value) != d {
		t.Fatalf("delay decision %+v, drew %v", last, d)
	}

	off := NewEntropy(5)
	off.Stream("store/faults").Decide("store.lost_reply", Certain)
	if len(off.Decisions()) != 0 || off.DecisionCount() != 1 {
		t.Fatal("decisions kept while recording is off")
	}
}

func TestStreamDrivesTheEnvRandom(t *testing.T) {
	a := env.NewRand(NewEntropy(2).Stream("agent-a/rand"))
	b := env.NewRand(NewEntropy(2).Stream("agent-a/rand"))
	for range 100 {
		if a.Int64N(1<<40) != b.Int64N(1<<40) {
			t.Fatal("same stream, different env random")
		}
	}
}
