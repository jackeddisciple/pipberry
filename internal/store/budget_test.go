package store_test

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func TestABudgetRefusesPastItsCapAndKeepsTheReserveForDecidingReads(t *testing.T) {
	ctx := context.Background()
	l := store.Limit(memory.New(memory.Config{}), store.Budget{ClassA: 3, ClassB: 5, Reserve: 2})
	for i := range 3 {
		if r := l.Put(ctx, store.PutRequest{Key: "k", Body: []byte{byte(i)}, Cond: store.Unconditional()}); r.Outcome != store.OK {
			t.Fatalf("put %d: %v", i, r.Outcome)
		}
	}
	if r := l.Put(ctx, store.PutRequest{Key: "k", Cond: store.Unconditional()}); r.Outcome != store.Exhausted || !errors.Is(r.Err, store.ErrBudget) {
		t.Fatalf("a put past the cap: %+v", r)
	}
	if r := l.List(ctx, store.ListRequest{}); r.Outcome != store.Exhausted {
		t.Fatalf("a list past the class A cap: %+v", r)
	}
	for i := range 3 {
		if r := l.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.OK {
			t.Fatalf("get %d: %v", i, r.Outcome)
		}
	}
	if r := l.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.Exhausted {
		t.Fatalf("an ordinary read may not touch the reserve: %+v", r)
	}
	if r := l.Head(ctx, "k"); r.Outcome != store.Exhausted {
		t.Fatalf("head: %+v", r)
	}
	for i := range 2 {
		if r := l.Get(ctx, store.GetRequest{Key: "k", Reserved: true}); r.Outcome != store.OK {
			t.Fatalf("reserved read %d: %v", i, r.Outcome)
		}
	}
	if r := l.Get(ctx, store.GetRequest{Key: "k", Reserved: true}); r.Outcome != store.Exhausted {
		t.Fatalf("the reserve is finite: %+v", r)
	}
	if a, b := l.Spent(); a != 3 || b != 5 {
		t.Fatalf("spent %d A, %d B", a, b)
	}
	if store.Exhausted.WriteEffect() != store.NotApplied || store.Exhausted.Retryable() || store.Exhausted.String() != "budget_exhausted" {
		t.Fatal("exhausted is a refusal that was never sent")
	}
}

func TestAnUncappedBudgetCountsAndNeverRefuses(t *testing.T) {
	ctx := context.Background()
	l := store.Limit(memory.New(memory.Config{}), store.Budget{Reserve: 10})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				l.Put(ctx, store.PutRequest{Key: "k", Cond: store.Unconditional()})
				l.Get(ctx, store.GetRequest{Key: "k"})
			}
		})
	}
	wg.Wait()
	if a, b := l.Spent(); a != 800 || b != 800 {
		t.Fatalf("spent %d A, %d B", a, b)
	}
}

func TestConcurrentSpendingNeverPassesTheCap(t *testing.T) {
	ctx := context.Background()
	l := store.Limit(memory.New(memory.Config{}), store.Budget{ClassA: 250})
	var mu sync.Mutex
	ok := 0
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 50 {
				if r := l.Put(ctx, store.PutRequest{Key: "k", Cond: store.Unconditional()}); r.Outcome == store.OK {
					mu.Lock()
					ok++
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	if a, _ := l.Spent(); ok != 250 || a != 250 {
		t.Fatalf("%d puts got through, %d counted", ok, a)
	}
}

func TestAMeterCapsEveryClientThatSharesIt(t *testing.T) {
	m := store.NewMeter(store.Budget{ClassA: 100, ClassB: 60, Reserve: 10})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				_ = m.Take(store.OpPut, false)
				_ = m.Take(store.OpGet, false)
				_ = m.Take(store.OpDelete, false)
			}
		})
	}
	wg.Wait()
	if got, want := m.Usage(), (store.Usage{Put: 100, Get: 50, Delete: 400}); got != want {
		t.Fatalf("used %v, want %v", got, want)
	}
	if err := m.Take(store.OpList, false); !errors.Is(err, store.ErrBudget) {
		t.Fatalf("a list past the class A cap: %v", err)
	}
	if a, b := m.Open(); a != 0 || b != 0 {
		t.Fatalf("%d and %d left for new work", a, b)
	}
	for i := range 10 {
		if err := m.Take(store.OpGet, true); err != nil {
			t.Fatalf("reserved read %d: %v", i, err)
		}
	}
	if err := m.Take(store.OpGet, true); !errors.Is(err, store.ErrBudget) {
		t.Fatalf("the reserve is finite: %v", err)
	}
}

// books is a ledger with little left in it.
type books struct {
	a, b, reserve uint64
	broken        error
}

func (l *books) Take(c store.Class, reserved bool) error {
	switch {
	case l.broken != nil:
		return l.broken
	case c == store.ClassA && l.a > 0:
		l.a--
	case c == store.ClassB && l.b > 0:
		l.b--
	case c == store.ClassB && reserved && l.reserve > 0:
		l.reserve--
	case c != store.ClassFree:
		return errors.New("nothing left this month")
	}
	return nil
}

func (l *books) Open() (classA, classB uint64) { return l.a, l.b }

func TestAMeterAsksItsLedgerToo(t *testing.T) {
	l := &books{a: 2, b: 1, reserve: 1}
	m := store.NewMeter(store.Budget{ClassA: 5, ClassB: 5, Reserve: 2}).With(l)
	if a, b := m.Open(); a != 2 || b != 1 {
		t.Fatalf("left %d and %d", a, b)
	}
	for _, step := range []struct {
		op       store.Op
		reserved bool
		ok       bool
	}{{store.OpPut, false, true}, {store.OpList, false, true}, {store.OpPut, false, false}, {store.OpGet, false, true}, {store.OpGet, false, false}, {store.OpGet, true, true}, {store.OpGet, true, false}, {store.OpDelete, false, true}} {
		err := m.Take(step.op, step.reserved)
		if (err == nil) != step.ok || err != nil && !errors.Is(err, store.ErrBudget) {
			t.Fatalf("%v, reserved %v: %v", step.op, step.reserved, err)
		}
	}
	if u := m.Usage(); u != (store.Usage{Put: 1, List: 1, Get: 2, Delete: 1}) {
		t.Fatalf("counted what never went out: %v", u)
	}
	// What the ledger refused does not count against the run either.
	l.a, l.b = 100, 100
	for i := range 3 {
		if err := errors.Join(m.Take(store.OpPut, false), m.Take(store.OpGet, true)); err != nil {
			t.Fatalf("request %d of the three left: %v", i, err)
		}
	}
	if m.Take(store.OpPut, false) == nil || m.Take(store.OpGet, true) == nil {
		t.Fatal("past the caps of the run")
	}
	m = store.NewMeter(store.Budget{}).With(&books{broken: errors.New("disk full")})
	if err := m.Take(store.OpPut, false); !errors.Is(err, store.ErrBudget) || m.Usage().Total() != 0 {
		t.Fatalf("a request nobody could book: %v", err)
	}
}

func TestAMeterBooksWhatAnotherProgramSends(t *testing.T) {
	m := store.NewMeter(store.Budget{ClassA: 10, ClassB: 100})
	if err := m.Take(store.OpPut, false); err != nil {
		t.Fatal(err)
	}
	if left, ok := m.Left(); !ok || left != (store.Budget{ClassA: 9, ClassB: 100}) {
		t.Fatalf("%+v %v", left, ok)
	}
	m.Charge(store.Usage{List: 4, Get: 40, Delete: 3})
	if left, ok := m.Left(); !ok || left != (store.Budget{ClassA: 5, ClassB: 60}) {
		t.Fatalf("%+v %v", left, ok)
	}
	if u := m.Usage(); u != (store.Usage{Put: 1, List: 4, Get: 40, Delete: 3}) {
		t.Fatalf("%+v", u)
	}
	m.Charge(store.Usage{Get: 60})
	if left, ok := m.Left(); ok {
		t.Fatalf("nothing is left of class B, and it says %+v", left)
	}
	if err := m.Take(store.OpGet, false); err == nil {
		t.Fatal("a read went through past the cap")
	}
	if left, ok := store.NewMeter(store.Budget{}).Left(); !ok || left != (store.Budget{}) {
		t.Fatalf("no cap: %+v %v", left, ok)
	}
}

func TestWhatSettlesTheWorkInHand(t *testing.T) {
	const a, b = store.SettleA, store.SettleB
	for _, c := range []struct {
		a, b   uint64
		groups int
		want   bool
	}{{a, b, 1, true}, {a - 1, b, 1, false}, {a, b - 1, 1, false}, {3 * a, 3 * b, 3, true}, {3*a - 1, 3 * b, 3, false}, {math.MaxUint64, math.MaxUint64, 1 << 20, true}, {0, 0, 0, true}} {
		if got := store.Settles(c.a, c.b, c.groups); got != c.want {
			t.Errorf("%d and %d left for %d groups: %v", c.a, c.b, c.groups, got)
		}
	}
	l := store.Limit(nil, store.Budget{ClassA: 5, ClassB: 9, Reserve: 2})
	if a, b := l.Open(); a != 5 || b != 7 {
		t.Fatalf("left %d and %d", a, b)
	}
	if a, b := store.Limit(nil, store.Budget{}).Open(); a != math.MaxUint64 || b != math.MaxUint64 {
		t.Fatalf("no cap: %d and %d", a, b)
	}
}

func TestTheMeterKnowsTheShareItUsed(t *testing.T) {
	m := store.NewMeter(store.Budget{ClassB: 10, Reserve: 5})
	for i := range 6 {
		if err := m.Take(store.OpGet, i == 5); err != nil {
			t.Fatal(err)
		}
	}
	if share, capped := m.Used(store.ClassB); share != 0.6 || !capped {
		t.Errorf("6 of 10: %v %v", share, capped)
	}
	for _, c := range []store.Class{store.ClassA, store.ClassFree} {
		if _, capped := m.Used(c); capped {
			t.Errorf("%v has no cap", c)
		}
	}
}
