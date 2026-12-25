package env

import (
	"sync"
	"testing"
	"time"
)

var (
	_ Env = (*System)(nil)
	_ Env = (*Manual)(nil)
)

func TestManualStartsAtZeroAndOnlyMovesWhenAdvanced(t *testing.T) {
	m := NewManual(1)
	if m.Now() != 0 || !m.Wall().Equal(Epoch) {
		t.Fatalf("start: now %v wall %v", m.Now(), m.Wall())
	}
	m.Advance(1500 * time.Millisecond)
	m.Advance(0)
	if m.Now() != 1500*time.Millisecond || !m.Wall().Equal(Epoch.Add(1500*time.Millisecond)) {
		t.Fatalf("after advance: now %v wall %v", m.Now(), m.Wall())
	}
}

func TestManualRejectsNegativeAdvance(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("negative advance did not panic")
		}
	}()
	NewManual(1).Advance(-time.Nanosecond)
}

func TestManualJumpMovesWallOnly(t *testing.T) {
	m := NewManual(1)
	m.Advance(time.Second)
	m.Jump(-3 * time.Hour)
	if m.Now() != time.Second {
		t.Fatalf("monotonic clock moved: %v", m.Now())
	}
	if want := Epoch.Add(time.Second - 3*time.Hour); !m.Wall().Equal(want) {
		t.Fatalf("wall %v, want %v", m.Wall(), want)
	}
}

func TestManualRandIsDeterministicPerSeed(t *testing.T) {
	a, b, c := NewManual(42).Rand(), NewManual(42).Rand(), NewManual(43).Rand()
	same, differ := true, false
	for range 64 {
		x, y, z := a.Uint64(), b.Uint64(), c.Uint64()
		same = same && x == y
		differ = differ || x != z
	}
	if !same || !differ {
		t.Fatalf("same seed equal: %v, different seed differs: %v", same, differ)
	}
}

func TestManualBuggifyIsPerSite(t *testing.T) {
	m := NewManual(1)
	if m.Buggify("commit.delay") {
		t.Fatal("buggify on by default")
	}
	m.SetBuggify("commit.delay", true)
	if !m.Buggify("commit.delay") || m.Buggify("other") {
		t.Fatal("buggify not scoped to its site")
	}
	m.SetBuggify("commit.delay", false)
	if m.Buggify("commit.delay") {
		t.Fatal("buggify not cleared")
	}
}

func TestManualIsSafeForConcurrentUse(t *testing.T) {
	m := NewManual(1)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				m.Advance(time.Microsecond)
				_ = m.Now()
				_ = m.Wall()
			}
		})
	}
	wg.Wait()
	if m.Now() != 8000*time.Microsecond {
		t.Fatalf("lost advances: %v", m.Now())
	}
}

func TestSystemClockIsMonotonicAndWallTracksRealTime(t *testing.T) {
	s := NewSystem()
	prev := s.Now()
	for range 1000 {
		now := s.Now()
		if now < prev {
			t.Fatalf("monotonic clock went back: %v then %v", prev, now)
		}
		prev = now
	}
	if d := time.Since(s.Wall()); d < -time.Second || d > time.Second {
		t.Fatalf("wall clock off by %v", d)
	}
}

func TestSystemNeverBuggifiesAndSeedsIndependently(t *testing.T) {
	a, b := NewSystem(), NewSystem()
	if a.Buggify("anything") {
		t.Fatal("production env buggified")
	}
	same := 0
	for range 4 {
		if a.Rand().Uint64() == b.Rand().Uint64() {
			same++
		}
	}
	if same == 4 {
		t.Fatal("two system envs share a random stream")
	}
}

func TestSitesAreSortedUniqueAndNeverFireInProduction(t *testing.T) {
	sites := Sites()
	if len(sites) != 9 {
		t.Fatalf("%d sites", len(sites))
	}
	for i, s := range sites {
		if i > 0 && sites[i-1] >= s {
			t.Fatalf("sites not sorted and unique: %v", sites)
		}
	}
	sys := NewSystem()
	for range 1000 {
		for _, s := range sites {
			if sys.Buggify(s) {
				t.Fatalf("production buggified %s", s)
			}
		}
	}
}

func TestAForkSharesTheClockAndNotTheRandomStream(t *testing.T) {
	a := NewSystem()
	time.Sleep(2 * time.Millisecond)
	b := a.Fork()
	if x, y := a.Now(), b.Now(); y < x || x < 2*time.Millisecond {
		t.Errorf("clocks at %v, then %v", x, y)
	}
	if a.Rand().Uint64() == b.Rand().Uint64() {
		t.Error("the same random stream")
	}
}

func TestEntropyIsTenRandomBytes(t *testing.T) {
	seen := map[[10]byte]bool{}
	var set [10]byte
	r := newRand(1)
	for range 100 {
		e := Entropy(r)
		seen[e] = true
		for i := range e {
			set[i] |= e[i]
		}
	}
	if len(seen) != 100 || set != [10]byte{255, 255, 255, 255, 255, 255, 255, 255, 255, 255} {
		t.Errorf("%d values, bits set in %x", len(seen), set)
	}
}
