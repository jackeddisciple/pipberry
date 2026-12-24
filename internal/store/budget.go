package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
)

// ErrBudget marks a request the budget refused before it reached the store.
var ErrBudget = errors.New("store: request budget exhausted")

// ReasonBudget starts the reason of every UNAVAILABLE that a budget caused.
const ReasonBudget = "BUDGET_EXHAUSTED"

// SettleA and SettleB are what a group may still send to settle the appends
// it has accepted: a segment and a commit for the batch in flight, the
// sealed one and the one filling up, each with a retry, and a few reads.
const (
	SettleA = 12
	SettleB = 4
)

// Settles reports whether what a budget has left covers that for this many
// groups. Work beyond it is refused before it is accepted, so that a budget
// never runs out under a commit in flight.
func Settles(leftA, leftB uint64, groups int) bool {
	n := uint64(max(groups, 0))
	return leftA >= n*SettleA && leftB >= n*SettleB
}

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

// Open is what is left for new work, so without the reserve.
func (l *Limited) Open() (classA, classB uint64) { return l.spend.open() }

func (l *Limited) Put(ctx context.Context, req PutRequest) Result {
	if l.spend.on(OpPut, false) == nil {
		return l.refuse(OpPut, req.Key)
	}
	return l.Store.Put(ctx, req)
}

func (l *Limited) List(ctx context.Context, req ListRequest) Result {
	if l.spend.on(OpList, false) == nil {
		return l.refuse(OpList, req.Prefix)
	}
	return l.Store.List(ctx, req)
}

func (l *Limited) Get(ctx context.Context, req GetRequest) Result {
	if l.spend.on(OpGet, req.Reserved) == nil {
		return l.refuse(OpGet, req.Key)
	}
	return l.Store.Get(ctx, req)
}

func (l *Limited) Head(ctx context.Context, key string) Result {
	if l.spend.on(OpHead, false) == nil {
		return l.refuse(OpHead, key)
	}
	return l.Store.Head(ctx, key)
}

func (l *Limited) refuse(op Op, key string) Result {
	return Result{Outcome: Exhausted, Code: "BudgetExhausted", Err: fmt.Errorf("%w: %s %q", ErrBudget, op, key)}
}

// Ledger books requests for longer than a run lasts, before they are sent.
type Ledger interface {
	Take(c Class, reserved bool) error
	// Open is what it would still book for new work, a reserve aside.
	Open() (classA, classB uint64)
}

// Meter counts and caps the HTTP requests of every client that shares it,
// SDK retries included, so a run made of many clients has one budget.
type Meter struct {
	spend  spend
	count  Counter
	ledger Ledger
}

func NewMeter(b Budget) *Meter {
	m := &Meter{}
	m.spend.cap(b)
	return m
}

// With makes l agree to each request as well. Only what Take lets out
// reaches it.
func (m *Meter) With(l Ledger) *Meter {
	m.ledger = l
	return m
}

// Take spends one request before it is sent. After an error it must not be.
func (m *Meter) Take(op Op, reserved bool) error {
	from := m.spend.on(op, reserved)
	if from == nil {
		return fmt.Errorf("%w: %s", ErrBudget, op)
	}
	if m.ledger != nil {
		if err := m.ledger.Take(op.Class(), reserved); err != nil {
			from.Add(^uint64(0))
			return fmt.Errorf("%w: %s: %w", ErrBudget, op, err)
		}
	}
	m.count.Add(op)
	return nil
}

func (m *Meter) Usage() Usage { return m.count.Usage() }

// Open is what is left for new work, so without the reserve.
func (m *Meter) Open() (classA, classB uint64) {
	classA, classB = m.spend.open()
	if m.ledger != nil {
		a, b := m.ledger.Open()
		classA, classB = min(classA, a), min(classB, b)
	}
	return classA, classB
}

// Used is the share of a class's cap that is spent. There may be no cap.
func (m *Meter) Used(c Class) (share float64, capped bool) {
	switch c {
	case ClassA:
		return shareOf(m.spend.a.Load(), m.spend.limit.ClassA)
	case ClassB:
		return shareOf(m.spend.b.Load()+m.spend.reserve.Load(), m.spend.limit.ClassB)
	default:
		return 0, false
	}
}

func shareOf(n, limit uint64) (float64, bool) {
	if limit == 0 {
		return 0, false
	}
	return float64(n) / float64(limit), true
}

// Left is what the caps still allow, for a program that sends requests of
// its own. It is not ok if a capped class has nothing left, because zero in
// a Budget means no cap.
func (m *Meter) Left() (left Budget, ok bool) {
	limit := m.spend.limit
	a, b := m.spend.a.Load(), m.spend.b.Load()+m.spend.reserve.Load()
	if limit.ClassA != 0 && a >= limit.ClassA || limit.ClassB != 0 && b >= limit.ClassB {
		return Budget{}, false
	}
	if limit.ClassA != 0 {
		left.ClassA = limit.ClassA - a
	}
	if limit.ClassB != 0 {
		left.ClassB = limit.ClassB - b
	}
	return left, true
}

// Charge books requests another program has already sent.
func (m *Meter) Charge(u Usage) {
	for _, op := range Ops() {
		n := u.Count(op)
		m.count.n[op].Add(n)
		switch op.Class() {
		case ClassA:
			m.spend.a.Add(n)
		case ClassB:
			m.spend.b.Add(n)
		case ClassFree:
		}
	}
}

type spend struct {
	limit         Budget
	a, b, reserve atomic.Uint64
	free          atomic.Uint64
}

func (s *spend) cap(b Budget) {
	b.Reserve = min(b.Reserve, b.ClassB)
	s.limit = b
}

func (s *spend) open() (classA, classB uint64) {
	of := func(n *atomic.Uint64, limit uint64, capped bool) uint64 {
		if !capped {
			return math.MaxUint64
		}
		return limit - min(n.Load(), limit)
	}
	return of(&s.a, s.limit.ClassA, s.limit.ClassA != 0), of(&s.b, s.limit.ClassB-s.limit.Reserve, s.limit.ClassB != 0)
}

// on spends one request and returns what it was spent from, or nil if there
// is nothing left. Class B spends the open part first, then the reserve if
// allowed.
func (s *spend) on(op Op, reserved bool) *atomic.Uint64 {
	switch op.Class() {
	case ClassA:
		if take(&s.a, s.limit.ClassA, s.limit.ClassA != 0) {
			return &s.a
		}
	case ClassB:
		if take(&s.b, s.limit.ClassB-s.limit.Reserve, s.limit.ClassB != 0) {
			return &s.b
		}
		if reserved && take(&s.reserve, s.limit.Reserve, true) {
			return &s.reserve
		}
	default:
		s.free.Add(1)
		return &s.free
	}
	return nil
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
