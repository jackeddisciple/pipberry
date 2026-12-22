package store_test

import (
	"context"
	"errors"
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
	for i := range 10 {
		if err := m.Take(store.OpGet, true); err != nil {
			t.Fatalf("reserved read %d: %v", i, err)
		}
	}
	if err := m.Take(store.OpGet, true); !errors.Is(err, store.ErrBudget) {
		t.Fatalf("the reserve is finite: %v", err)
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
