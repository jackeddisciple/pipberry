package sim

import (
	"slices"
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

func TestDecisionsAreKeyedByStreamSiteAndCall(t *testing.T) {
	e := NewEntropy(9)
	e.RecordDecisions(true)
	a, b := e.Stream("a"), e.Stream("b")
	var want []DecisionKey
	for i := range 50 {
		if a.Decide("x", Percent(40)) {
			want = append(want, DecisionKey{"a", "x", uint64(i)})
		}
		if i%5 == 0 {
			b.Pick("y", 4)
			want = append(want, DecisionKey{"b", "y", uint64(i / 5)})
		}
	}
	var got []DecisionKey
	for _, d := range e.Decisions() {
		got = append(got, d.Key())
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
}

// A driven stream takes its decisions from the log, defaults where the log
// is silent, and still draws as often, so later draws do not move.
func TestDrivenDecisionsFollowTheLogAndDefaultToNoFault(t *testing.T) {
	draw := func(e *Entropy) (hits []bool, delays []time.Duration, picks []int, tail uint64) {
		s := e.Stream("s")
		for range 40 {
			hits = append(hits, s.Decide("f", Percent(50)))
			delays = append(delays, s.Choose("d", time.Second, time.Minute))
			picks = append(picks, s.Pick("p", 3))
		}
		return hits, delays, picks, s.Uint64()
	}
	rec := NewEntropy(4)
	rec.RecordDecisions(true)
	h1, d1, p1, t1 := draw(rec)

	full := NewEntropy(4)
	full.Drive(rec.Decisions())
	h2, d2, p2, t2 := draw(full)
	if !slices.Equal(h1, h2) || !slices.Equal(d1, d2) || !slices.Equal(p1, p2) || t1 != t2 {
		t.Fatal("the full log did not replay the seed")
	}

	empty := NewEntropy(4)
	empty.Drive(nil)
	h3, d3, p3, t3 := draw(empty)
	for i := range h3 {
		if h3[i] || d3[i] != time.Second || p3[i] != 0 {
			t.Fatalf("draw %d: %v %v %v, want defaults", i, h3[i], d3[i], p3[i])
		}
	}
	if t3 != t1 {
		t.Fatal("defaults shifted the stream")
	}

	edited := NewEntropy(4)
	edited.Drive([]Decision{{Stream: "s", Site: "f", N: 7, Value: 1}, {Stream: "s", Site: "d", N: 2, Value: uint64(time.Hour)}, {Stream: "s", Site: "p", N: 3, Value: 2}})
	h4, d4, p4, _ := draw(edited)
	if !h4[7] || slices.Contains(h4[:7], true) || d4[2] != time.Second || p4[3] != 2 {
		t.Fatalf("edited log: hit %v, out of range delay %v, pick %v", h4[7], d4[2], p4[3])
	}
}
