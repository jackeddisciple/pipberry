package store

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
)

// ErrBudget marks a request the budget refused before it reached the store.
var ErrBudget = errors.New("store: request budget exhausted")

// Budget caps the requests one process sends, per pricing class. Zero
// means no cap. Reserve is held back from the class B cap for reads that
// decide a write already sent, so a commit in flight can always be read
// back once everything else is refused.
type Budget struct {
	ClassA, ClassB uint64
	Reserve        uint64
}

// Limited is a Store that refuses requests past its Budget with Exhausted.
type Limited struct {
	Store
	spend spend
}

func Limit(s Store, b Budget) *Limited {
	l := &Limited{Store: s}
	l.spend.cap(b)
	return l
}

// Spent reports the requests sent so far per class, reserved reads included.
func (l *Limited) Spent() (classA, classB uint64) {
	return l.spend.a.Load(), l.spend.b.Load() + l.spend.reserve.Load()
}

func (l *Limited) Put(ctx context.Context, req PutRequest) Result {
	if !l.spend.on(OpPut, false) {
		return l.refuse(OpPut, req.Key)
	}
	return l.Store.Put(ctx, req)
}

func (l *Limited) List(ctx context.Context, req ListRequest) Result {
	if !l.spend.on(OpList, false) {
		return l.refuse(OpList, req.Prefix)
	}
	return l.Store.List(ctx, req)
}

func (l *Limited) Get(ctx context.Context, req GetRequest) Result {
	if !l.spend.on(OpGet, req.Reserved) {
		return l.refuse(OpGet, req.Key)
	}
	return l.Store.Get(ctx, req)
}

func (l *Limited) Head(ctx context.Context, key string) Result {
	if !l.spend.on(OpHead, false) {
		return l.refuse(OpHead, key)
	}
	return l.Store.Head(ctx, key)
}

func (l *Limited) refuse(op Op, key string) Result {
	return Result{Outcome: Exhausted, Code: "BudgetExhausted", Err: fmt.Errorf("%w: %s %q", ErrBudget, op, key)}
}

// Meter counts and caps the HTTP requests of every client that shares it,
// SDK retries included, so a run made of many clients has one budget.
type Meter struct {
	spend spend
	count Counter
}

func NewMeter(b Budget) *Meter {
	m := &Meter{}
	m.spend.cap(b)
	return m
}

// Take spends one request before it is sent. After an error it must not be.
func (m *Meter) Take(op Op, reserved bool) error {
	if !m.spend.on(op, reserved) {
		return fmt.Errorf("%w: %s", ErrBudget, op)
	}
	m.count.Add(op)
	return nil
}

func (m *Meter) Usage() Usage { return m.count.Usage() }

type spend struct {
	limit         Budget
	a, b, reserve atomic.Uint64
}

func (s *spend) cap(b Budget) {
	b.Reserve = min(b.Reserve, b.ClassB)
	s.limit = b
}

// on spends one request. Class B spends the open part first, then the
// reserve if allowed.
func (s *spend) on(op Op, reserved bool) bool {
	switch op.Class() {
	case ClassA:
		return take(&s.a, s.limit.ClassA, s.limit.ClassA != 0)
	case ClassB:
		return take(&s.b, s.limit.ClassB-s.limit.Reserve, s.limit.ClassB != 0) ||
			reserved && take(&s.reserve, s.limit.Reserve, true)
	default:
		return true
	}
}

// take counts one request, unless capped and limit is reached.
func take(n *atomic.Uint64, limit uint64, capped bool) bool {
	for {
		cur := n.Load()
		if capped && cur >= limit {
			return false
		}
		if n.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}
