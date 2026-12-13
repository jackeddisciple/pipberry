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
	b       Budget
	a, b1   atomic.Uint64
	reserve atomic.Uint64
}

func Limit(s Store, b Budget) *Limited {
	b.Reserve = min(b.Reserve, b.ClassB)
	return &Limited{Store: s, b: b}
}

// Spent reports the requests sent so far per class, reserved reads included.
func (l *Limited) Spent() (classA, classB uint64) {
	return l.a.Load(), l.b1.Load() + l.reserve.Load()
}

func (l *Limited) Put(ctx context.Context, req PutRequest) Result {
	if !take(&l.a, l.b.ClassA, l.b.ClassA != 0) {
		return l.refuse(OpPut, req.Key)
	}
	return l.Store.Put(ctx, req)
}

func (l *Limited) List(ctx context.Context, req ListRequest) Result {
	if !take(&l.a, l.b.ClassA, l.b.ClassA != 0) {
		return l.refuse(OpList, req.Prefix)
	}
	return l.Store.List(ctx, req)
}

func (l *Limited) Get(ctx context.Context, req GetRequest) Result {
	if !l.read(req.Reserved) {
		return l.refuse(OpGet, req.Key)
	}
	return l.Store.Get(ctx, req)
}

func (l *Limited) Head(ctx context.Context, key string) Result {
	if !l.read(false) {
		return l.refuse(OpHead, key)
	}
	return l.Store.Head(ctx, key)
}

// read spends class B: the open part first, then the reserve if allowed.
func (l *Limited) read(reserved bool) bool {
	capped := l.b.ClassB != 0
	if take(&l.b1, l.b.ClassB-l.b.Reserve, capped) {
		return true
	}
	return reserved && take(&l.reserve, l.b.Reserve, true)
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

func (l *Limited) refuse(op Op, key string) Result {
	return Result{Outcome: Exhausted, Code: "BudgetExhausted", Err: fmt.Errorf("%w: %s %q", ErrBudget, op, key)}
}
