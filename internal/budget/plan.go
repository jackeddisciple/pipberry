package budget

import (
	"errors"
	"fmt"
	"math"

	"github.com/jackeddisciple/pipberry/internal/store"
)

// ErrRefused marks a run that may not start.
var ErrRefused = errors.New("refused")

// Ask is a run that wants to start on a store that may bill for it.
type Ask struct {
	Profile *store.Profile
	// Projected is the least it will send, as far as anyone can tell.
	Projected Spent
	// Caps are the most it may send, zero for no cap.
	Caps Spent
	// Used is what the provider was sent this month and Month what it may
	// be. Nil means only the price limits it.
	Used  Spent
	Month *Spent
	// AllowedUSD is what the run may cost at worst, nil if nobody said.
	AllowedUSD *float64
	// Exact: refuse the run rather than lower its caps to what is allowed.
	Exact bool
}

// Plan is what a run may send, and what that costs at worst.
type Plan struct {
	Caps store.Budget
	// Month is what everybody together may send this month, nil for no limit.
	Month *Spent
	// CostUSD is the price of everything Caps allows, less what is left of
	// what the provider gives away.
	CostUSD float64
	Priced  bool
}

// Agree decides whether the run may start, and caps it so that it cannot
// cost more than allowed whatever it has to send again.
func (a Ask) Agree() (Plan, error) {
	caps, need := Spent{unlimited(a.Caps.ClassA), unlimited(a.Caps.ClassB)}, a.Projected
	refuse := func(format string, args ...any) (Plan, error) {
		return a.plan(caps), fmt.Errorf("%w: "+format, append([]any{ErrRefused}, args...)...)
	}
	if need.ClassA > caps.ClassA || need.ClassB > caps.ClassB {
		return a.plan(caps), PastCaps(need, caps)
	}
	if f := a.Profile.FreeTier; f != nil && a.AllowedUSD != nil && *a.AllowedUSD == 0 {
		// Others may use up what is free while this run is at it.
		free := Spent{f.ClassAPerMonth, f.ClassBPerMonth}
		if a.Month != nil {
			free = Spent{min(free.ClassA, a.Month.ClassA), min(free.ClassB, a.Month.ClassB)}
		}
		a.Month = &free
	}
	if a.Month != nil {
		left := a.Month.Minus(a.Used)
		for _, c := range []struct {
			name              string
			need, left, month uint64
		}{{"A", need.ClassA, left.ClassA, a.Month.ClassA}, {"B", need.ClassB, left.ClassB, a.Month.ClassB}} {
			if c.left == 0 || c.need > c.left {
				return refuse("%d of %d class %s requests are left for %s this month and the run needs about %d (see pipberry budget)", c.left, c.month, c.name, a.Profile.Provider, c.need)
			}
		}
		caps = Spent{min(caps.ClassA, left.ClassA), min(caps.ClassB, left.ClassB)}
	}
	atWorst, priced := a.cost(caps)
	atLeast, _ := a.cost(need)
	switch {
	case !priced:
		return refuse("the profile of %s has no prices, so nobody knows what a run costs", a.Profile.Provider)
	case a.AllowedUSD == nil:
		return refuse("requests to %s may be billed, pass --allow-spend if up to $%s is fine", a.Profile.Provider, Dollars(atWorst))
	case atWorst > *a.AllowedUSD && a.Exact:
		return refuse("the run may cost up to $%s and at most $%s is allowed", Dollars(atWorst), Dollars(*a.AllowedUSD))
	case atLeast > *a.AllowedUSD:
		return refuse("the run would cost about $%s and at most $%s is allowed", Dollars(atLeast), Dollars(*a.AllowedUSD))
	case atWorst > *a.AllowedUSD:
		caps = a.shrink(caps)
	}
	if caps.ClassA == 0 || caps.ClassB == 0 {
		return refuse("at most $%s is allowed, and that buys nothing from %s", Dollars(*a.AllowedUSD), a.Profile.Provider)
	}
	return a.plan(caps), nil
}

// PastCaps refuses a run that needs more than it may send.
func PastCaps(need, caps Spent) error {
	return fmt.Errorf("%w: the run would send about %d class A and %d class B requests, more than its caps of %d and %d", ErrRefused, need.ClassA, need.ClassB, caps.ClassA, caps.ClassB)
}

func (a Ask) plan(caps Spent) Plan {
	usd, priced := a.cost(caps)
	return Plan{Caps: store.Budget{ClassA: caps.ClassA, ClassB: caps.ClassB, Reserve: ReserveOf(caps.ClassB)}, Month: a.Month, CostUSD: usd, Priced: priced}
}

// cost is what sending s adds to this month's bill.
func (a Ask) cost(s Spent) (float64, bool) {
	before, ok := a.Profile.CostUSD(a.Used.ClassA, a.Used.ClassB)
	after, _ := a.Profile.CostUSD(addUp(a.Used.ClassA, s.ClassA), addUp(a.Used.ClassB, s.ClassB))
	return after - before, ok
}

// shrink finds the largest caps between what is needed and what was asked
// for that cost no more than allowed.
func (a Ask) shrink(caps Spent) Spent {
	at := func(f float64) Spent {
		part := func(least, most uint64) uint64 { return least + uint64(f*float64(most-least)) }
		return Spent{part(a.Projected.ClassA, caps.ClassA), part(a.Projected.ClassB, caps.ClassB)}
	}
	low, high := 0.0, 1.0
	for range 60 {
		mid := (low + high) / 2
		if usd, _ := a.cost(at(mid)); usd <= *a.AllowedUSD {
			low = mid
		} else {
			high = mid
		}
	}
	return at(low)
}

func unlimited(n uint64) uint64 {
	if n == 0 {
		return math.MaxUint64
	}
	return n
}

// ReserveOf is how many of n class B requests are kept for reading back
// commits in flight: enough to ask for hundreds of them several times over.
func ReserveOf(n uint64) uint64 { return min(max(n/100, 1000), n/4, 10_000) }

func (p Plan) String() string {
	if !p.Priced {
		return fmt.Sprintf("at most %d class A and %d class B requests", p.Caps.ClassA, p.Caps.ClassB)
	}
	return fmt.Sprintf("at most %d class A and %d class B requests, $%s after what is free each month", p.Caps.ClassA, p.Caps.ClassB, Dollars(p.CostUSD))
}
