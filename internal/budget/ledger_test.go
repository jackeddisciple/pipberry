package budget

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/store"
)

var (
	r2       = Key{Provider: "cloudflare-r2", Bucket: "logs"}
	other    = Key{Provider: "cloudflare-r2", Bucket: "lab"}
	december = time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)
)

func ledger(t testing.TB) *Ledger {
	l := Open(filepath.Join(t.TempDir(), "deep", "budget.json"))
	l.now = func() time.Time { return december }
	return l
}

func used(t testing.TB, l *Ledger, k Key) Spent {
	t.Helper()
	b, err := l.Read()
	if err != nil {
		t.Fatal(err)
	}
	return b.Of(l.Month(), k)
}

func start(t testing.TB, l *Ledger, k Key, limit *Spent, reserve uint64) *Run {
	t.Helper()
	r, err := l.Start(k, limit, reserve)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func take(t testing.TB, r *Run, c store.Class, n int) {
	t.Helper()
	for i := range n {
		if err := r.Take(c, false); err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
}

func TestARunBooksWhatItSends(t *testing.T) {
	l := ledger(t)
	r := start(t, l, r2, nil, 0)
	take(t, r, store.ClassA, 7)
	take(t, r, store.ClassB, 11)
	take(t, r, store.ClassFree, 5)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if got := used(t, l, r2); got != (Spent{7, 11}) {
		t.Fatalf("booked %+v", got)
	}
	r = start(t, l, r2, nil, 0)
	take(t, r, store.ClassA, 1)
	o := start(t, l, other, nil, 0)
	take(t, o, store.ClassA, 2)
	if err := errors.Join(r.Close(), o.Close()); err != nil {
		t.Fatal(err)
	}
	b, _ := l.Read()
	if got := b.Of("2026-12", r2); got != (Spent{8, 11}) {
		t.Fatalf("booked %+v", got)
	}
	if got := b.Total("2026-12", r2.Provider); got != (Spent{10, 11}) {
		t.Fatalf("the provider bills its buckets together: %+v", got)
	}
	if fi, err := os.Stat(l.path); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("%v %v", fi, err)
	}
}

// A process that dies books at most a block too many, and never too few.
func TestACrashNeverForgetsARequest(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		dir, err := os.MkdirTemp("", "ledger")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)
		l := Open(filepath.Join(dir, "budget.json"))
		var sent Spent
		crashes := uint64(0)
		for range rapid.IntRange(1, 6).Draw(t, "runs") {
			reserve := rapid.Uint64Range(0, 50).Draw(t, "reserve")
			r, err := l.Start(r2, nil, reserve)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range rapid.SliceOfN(rapid.SampledFrom([]store.Class{store.ClassA, store.ClassB}), 0, 700).Draw(t, "requests") {
				if err := r.Take(c, false); err != nil {
					t.Fatal(err)
				}
				sent.add(c, 1)
			}
			if rapid.Bool().Draw(t, "crash") {
				crashes++
			} else if err := r.Close(); err != nil {
				t.Fatal(err)
			}
		}
		b, err := l.Read()
		if err != nil {
			t.Fatal(err)
		}
		got := b.Of(l.Month(), r2)
		if got.ClassA < sent.ClassA || got.ClassB < sent.ClassB {
			t.Fatalf("booked %+v, sent %+v", got, sent)
		}
		if got.ClassA > sent.ClassA+crashes*blockA || got.ClassB > sent.ClassB+crashes*(blockB+50) {
			t.Fatalf("booked %+v, sent %+v with %d crashes", got, sent, crashes)
		}
	})
}

// Several processes share the file. Handles of their own lock each other out
// as processes do.
func TestRunsAtOnce(t *testing.T) {
	l := ledger(t)
	limit := Spent{ClassA: 5000, ClassB: 1 << 40}
	var wg sync.WaitGroup
	var sent atomic.Uint64
	for range 8 {
		own := Open(l.path)
		own.now = l.now
		r := start(t, own, r2, &limit, 0)
		wg.Go(func() {
			for range 1000 {
				if r.Take(store.ClassA, false) == nil {
					sent.Add(1)
				}
			}
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if n := sent.Load(); n != 5000 {
		t.Fatalf("sent %d of a budget of 5000", n)
	}
	if got := used(t, l, r2); got.ClassA != 5000 {
		t.Fatalf("booked %+v", got)
	}
}

// What is kept for reading back outlives everything else.
func TestTheReserveIsForReadBacks(t *testing.T) {
	l := ledger(t)
	r := start(t, l, r2, &Spent{ClassA: 3, ClassB: 10}, 4)
	take(t, r, store.ClassB, 6)
	if a, b := r.Open(); a != 3 || b != 0 {
		t.Fatalf("left %d and %d", a, b)
	}
	if err := r.Take(store.ClassB, false); !errors.Is(err, ErrMonth) {
		t.Fatalf("a read past the open part: %v", err)
	}
	for range 4 {
		if err := r.Take(store.ClassB, true); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Take(store.ClassB, true); !errors.Is(err, ErrMonth) {
		t.Fatalf("past the reserve: %v", err)
	}
	take(t, r, store.ClassA, 3)
	if err := r.Take(store.ClassA, true); !errors.Is(err, ErrMonth) {
		t.Fatalf("a write past the limit: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if got := used(t, l, r2); got != (Spent{3, 10}) {
		t.Fatalf("booked %+v", got)
	}
	if _, err := l.Start(r2, &Spent{ClassA: 3, ClassB: 10}, 1); !errors.Is(err, ErrMonth) {
		t.Fatalf("no reserve left, and it started: %v", err)
	}
}

func TestLendingBooksEverythingUntilItIsSettled(t *testing.T) {
	l := ledger(t)
	limit := &Spent{ClassA: 100, ClassB: 1000}
	settle, err := l.Lend(r2, limit, Spent{ClassA: 60, ClassB: 900})
	if err != nil {
		t.Fatal(err)
	}
	if got := used(t, l, r2); got != (Spent{60, 900}) {
		t.Fatalf("booked %+v before it is settled", got)
	}
	if _, err := l.Lend(other, limit, Spent{ClassA: 41}); !errors.Is(err, ErrMonth) {
		t.Fatalf("lent what is not there: %v", err)
	}
	if err := settle(Spent{ClassA: 7, ClassB: 950}); err != nil {
		t.Fatal(err)
	}
	if got := used(t, l, r2); got != (Spent{7, 950}) {
		t.Fatalf("settled at %+v", got)
	}
}

func TestANewMonthStartsOver(t *testing.T) {
	l := ledger(t)
	at := december
	l.now = func() time.Time { return at }
	r := start(t, l, r2, &Spent{ClassA: 5, ClassB: 20}, 5)
	take(t, r, store.ClassA, 5)
	take(t, r, store.ClassB, 2)
	if r.Take(store.ClassA, false) == nil {
		t.Fatal("past the limit of december")
	}
	at = time.Date(2027, 1, 1, 0, 0, 1, 0, time.UTC)
	take(t, r, store.ClassA, 4)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	b, _ := l.Read()
	if dec, jan := b.Of("2026-12", r2), b.Of("2027-01", r2); dec != (Spent{5, 2}) || jan != (Spent{4, 0}) {
		t.Fatalf("december %+v, january %+v", dec, jan)
	}
}

// A month that begins with less than the reserve starts nothing, however
// often it is asked, and the old month keeps what was booked in it.
func TestANewMonthNeedsItsReserveToo(t *testing.T) {
	l := ledger(t)
	at := december
	l.now = func() time.Time { return at }
	r := start(t, l, r2, &Spent{ClassA: 500, ClassB: 20}, 5)
	take(t, r, store.ClassA, 3)
	at = time.Date(2027, 1, 1, 0, 0, 1, 0, time.UTC)
	if err := l.Update(func(b *Book) error {
		b.Set("2027-01", other, Spent{ClassB: 16})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if err := r.Take(store.ClassA, false); !errors.Is(err, ErrMonth) {
			t.Fatalf("take %d without a reserve: %v", i, err)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	b, _ := l.Read()
	if dec, jan := b.Of("2026-12", r2), b.Of("2027-01", r2); dec != (Spent{ClassA: 3}) || jan != (Spent{}) {
		t.Fatalf("december %+v, january %+v", dec, jan)
	}
}

func TestLimits(t *testing.T) {
	free := &store.Profile{Provider: "cloudflare-r2", FreeTier: &store.FreeTier{ClassAPerMonth: 1_000_000, ClassBPerMonth: 10_000_000}}
	l := ledger(t)
	b, err := l.Read()
	if err != nil {
		t.Fatal(err)
	}
	if got := b.Limit(free); got == nil || *got != (Spent{1_000_000, 10_000_000}) {
		t.Fatalf("from the profile: %+v", got)
	}
	if got := b.Limit(&store.Profile{Provider: "aws-s3"}); got != nil {
		t.Fatalf("no free tier: %+v", got)
	}
	if err := l.Update(func(b *Book) error {
		b.SetLimit("cloudflare-r2", &Spent{500, 600})
		b.Set(l.Month(), other, Spent{73175, 63530})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	b, _ = l.Read()
	if got := b.Limit(free); *got != (Spent{500, 600}) || b.Total(l.Month(), "cloudflare-r2").ClassA != 73175 {
		t.Fatalf("set by hand: %+v, %+v", got, b)
	}
}

// Nothing is sent, and nothing is lost, when the file cannot be trusted.
func TestADamagedLedgerStopsARun(t *testing.T) {
	for name, body := range map[string]string{
		"garbage": "{", "unknown field": `{"schema":1,"months":{},"extra":1}`, "newer": `{"schema":2,"months":{}}`, "empty": "", "trailing": `{"schema":1,"months":{}}{}`,
		"month": `{"schema":1,"months":{"December":{}}}`,
	} {
		l := ledger(t)
		if err := os.MkdirAll(filepath.Dir(l.path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(l.path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := l.Start(r2, nil, 0); err == nil || !strings.Contains(err.Error(), "budget reset") {
			t.Errorf("%s: %v", name, err)
		}
		if after, _ := os.ReadFile(l.path); string(after) != body {
			t.Errorf("%s: the file changed to %q", name, after)
		}
	}
}

// A ledger that can no longer be written refuses what it cannot book.
func TestNothingIsSentUnbooked(t *testing.T) {
	l := ledger(t)
	r := start(t, l, r2, nil, 0)
	take(t, r, store.ClassA, blockA)
	if err := os.WriteFile(l.path, []byte("gone"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := r.Take(store.ClassA, false); err == nil {
		t.Fatal("sent a request nobody booked")
	}

	l = ledger(t)
	r = start(t, l, r2, nil, 0)
	take(t, r, store.ClassA, blockA)
	dir := filepath.Dir(l.path)
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(dir, 0o700) }()
	if os.WriteFile(filepath.Join(dir, "probe"), nil, 0o600) == nil {
		t.Skip("this user can write anywhere")
	}
	for i := range 3 {
		if err := r.Take(store.ClassA, false); err == nil {
			t.Fatalf("take %d: the block was not written down, and still used", i)
		}
	}
}

func TestDollarsNeverRoundDown(t *testing.T) {
	for v, want := range map[float64]string{0: "0", 0.001: "0.01", 0.14: "0.14", 0.141: "0.15", 2: "2", 1.5: "1.50"} {
		if got := Dollars(v); got != want {
			t.Errorf("%v is printed as %s, want %s", v, got, want)
		}
	}
}

// The share is of the whole month: what others sent counts, and what is
// booked but not sent does not.
func TestTheShareOfTheMonth(t *testing.T) {
	l := ledger(t)
	limit := &Spent{ClassA: 1000, ClassB: 10_000}
	take(t, start(t, l, other, limit, 0), store.ClassA, 200)
	r := start(t, l, r2, limit, 500)
	take(t, r, store.ClassA, 50)
	for c, want := range map[store.Class]float64{store.ClassA: 0.25, store.ClassB: 0} {
		if share, capped := r.Used(c); !capped || share < want-1e-9 || share > want+1e-9 {
			t.Errorf("%v: %v %v, want %v", c, share, capped, want)
		}
	}
	if _, capped := r.Used(store.ClassFree); capped {
		t.Error("deletes are free")
	}
	if _, capped := start(t, l, Key{Provider: "minio"}, nil, 0).Used(store.ClassA); capped {
		t.Error("a share of no limit")
	}
}
