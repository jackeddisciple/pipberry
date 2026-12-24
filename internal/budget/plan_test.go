package budget

import (
	"errors"
	"math"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/profiles"
)

func usd(v float64) *float64 { return &v }

func load(t *testing.T, name string) *store.Profile {
	t.Helper()
	p, err := profiles.Load(name)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestWhatMayStart(t *testing.T) {
	r2, aws := load(t, "cloudflare-r2"), load(t, "aws-s3")
	free := &Spent{1_000_000, 10_000_000}
	run, caps := Spent{20_000, 10_000}, Spent{100_000, 1_000_000}
	for _, c := range []struct {
		name    string
		ask     Ask
		refused string
		want    Spent
		cost    float64
	}{
		{name: "inside the free tier", ask: Ask{Profile: r2, Projected: run, Caps: caps, Month: free, AllowedUSD: usd(0)}, want: caps},
		{name: "nobody asked", ask: Ask{Profile: r2, Projected: run, Caps: caps, Month: free}, refused: "pass --allow-spend"},
		{name: "past its caps", ask: Ask{Profile: r2, Projected: Spent{100_001, 0}, Caps: caps, Month: free, AllowedUSD: usd(9)}, refused: "more than its caps of 100000 and 1000000"},
		{name: "little left this month", ask: Ask{Profile: r2, Projected: run, Caps: caps, Used: Spent{975_000, 0}, Month: free, AllowedUSD: usd(0)}, want: Spent{25_000, 1_000_000}},
		{name: "too little left this month", ask: Ask{Profile: r2, Projected: run, Caps: caps, Used: Spent{980_001, 0}, Month: free, AllowedUSD: usd(9)}, refused: "19999 of 1000000 class A"},
		{name: "nothing left", ask: Ask{Profile: r2, Caps: caps, Used: Spent{1_000_000, 0}, Month: free, AllowedUSD: usd(9)}, refused: "0 of 1000000 class A"},
		{name: "a limit past the free tier", ask: Ask{Profile: r2, Projected: run, Caps: caps, Used: Spent{990_000, 0}, Month: &Spent{2_000_000, 10_000_000}, AllowedUSD: usd(1)}, want: caps, cost: 0.405},
		{name: "paid", ask: Ask{Profile: aws, Projected: run, Caps: caps, AllowedUSD: usd(0.90)}, want: caps, cost: 0.90},
		{name: "paid and nothing allowed", ask: Ask{Profile: aws, Projected: run, Caps: caps, AllowedUSD: usd(0)}, refused: "would cost about $0.11"},
		{name: "paid and too little allowed", ask: Ask{Profile: aws, Projected: run, Caps: caps, AllowedUSD: usd(0.10)}, refused: "at most $0.10"},
		{name: "strict about its caps", ask: Ask{Profile: aws, Projected: run, Caps: caps, AllowedUSD: usd(0.89), Exact: true}, refused: "may cost up to $0.90 and at most $0.89"},
		{name: "nothing projected and nothing allowed", ask: Ask{Profile: aws, Caps: caps, AllowedUSD: usd(0)}, refused: "at most $0"},
		{name: "no price", ask: Ask{Profile: &store.Profile{Provider: "somebody"}, Projected: run, Caps: caps, AllowedUSD: usd(9)}, refused: "no prices"},
	} {
		plan, err := c.ask.Agree()
		switch {
		case c.refused != "":
			if !errors.Is(err, ErrRefused) || !strings.Contains(err.Error(), c.refused) {
				t.Errorf("%s: %v, want a refusal with %q", c.name, err, c.refused)
			}
		case err != nil || SpentCaps(plan.Caps) != c.want || math.Abs(plan.CostUSD-c.cost) > 1e-9:
			t.Errorf("%s: %+v %v, want caps %+v for $%v", c.name, plan, err, c.want, c.cost)
		}
	}
}

// With nothing allowed, a raised limit does not matter: the run stops where
// the free tier does, however much others use of it meanwhile.
func TestNothingAllowedStaysInsideTheFreeTier(t *testing.T) {
	l := ledger(t)
	r2 := load(t, "cloudflare-r2")
	k := Key{Provider: r2.Provider, Bucket: "logs"}
	if err := l.Update(func(b *Book) error { b.Set(l.Month(), k, Spent{999_700, 0}); return nil }); err != nil {
		t.Fatal(err)
	}
	ask := Ask{Profile: r2, Projected: Spent{100, 100}, Caps: Spent{200, 5000}, Used: Spent{999_700, 0}, Month: &Spent{5_000_000, 50_000_000}, AllowedUSD: usd(0)}
	sent := 0
	for range 2 {
		plan, err := ask.Agree()
		if err != nil {
			t.Fatal(err)
		}
		r := start(t, l, k, plan.Month, 0)
		m := store.NewMeter(plan.Caps).With(r)
		for m.Take(store.OpPut, false) == nil {
			sent++
		}
	}
	if sent != 300 {
		t.Fatalf("two runs sent %d of the 300 that were free", sent)
	}
	ask.AllowedUSD = usd(1)
	if plan, err := ask.Agree(); err != nil || plan.Month.ClassA != 5_000_000 {
		t.Fatalf("with money the limit is what was set: %+v %v", plan, err)
	}
}

func TestCapsShrinkToTheMoney(t *testing.T) {
	plan, err := Ask{Profile: load(t, "aws-s3"), Projected: Spent{1000, 1000}, Caps: Spent{100_000, 1_000_000}, AllowedUSD: usd(0.45)}.Agree()
	if err != nil {
		t.Fatal(err)
	}
	if plan.CostUSD > 0.45 || plan.CostUSD < 0.449 || plan.Caps.ClassA < 49_000 || plan.Caps.ClassB < 490_000 {
		t.Fatalf("half the money: %+v", plan)
	}
}

// Whatever is agreed on, sending all of it stays inside every limit.
func TestARunCannotCostMoreThanAllowed(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := func(name string, most uint64) uint64 { return rapid.Uint64Range(0, most).Draw(t, name) }
		p := &store.Profile{Provider: "x", Prices: &store.Prices{ClassAPerMillionUSD: float64(n("price a", 10)), ClassBPerMillionUSD: float64(n("price b", 3))}}
		if rapid.Bool().Draw(t, "free tier") {
			p.FreeTier = &store.FreeTier{ClassAPerMonth: n("free a", 1e6), ClassBPerMonth: n("free b", 1e7)}
		}
		a := Ask{Profile: p, Projected: Spent{n("a", 1e6), n("b", 1e7)}, Caps: Spent{n("cap a", 1e6), n("cap b", 1e7)}, Used: Spent{n("used a", 2e6), n("used b", 2e7)}, AllowedUSD: usd(float64(n("cents", 500)) / 100), Exact: rapid.Bool().Draw(t, "exact")}
		if rapid.Bool().Draw(t, "month") {
			a.Month = &Spent{n("month a", 2e6), n("month b", 2e7)}
		}
		plan, err := a.Agree()
		if err != nil {
			if !errors.Is(err, ErrRefused) {
				t.Fatal(err)
			}
			return
		}
		got := SpentCaps(plan.Caps)
		before, _ := p.CostUSD(a.Used.ClassA, a.Used.ClassB)
		after, _ := p.CostUSD(a.Used.ClassA+got.ClassA, a.Used.ClassB+got.ClassB)
		switch {
		case got.ClassA == 0 || got.ClassB == 0:
			t.Fatalf("a cap of zero is no cap: %+v", plan)
		case got.ClassA < a.Projected.ClassA || got.ClassB < a.Projected.ClassB:
			t.Fatalf("less than the run needs: %+v", plan)
		case a.Caps.ClassA > 0 && got.ClassA > a.Caps.ClassA || a.Caps.ClassB > 0 && got.ClassB > a.Caps.ClassB:
			t.Fatalf("more than its caps: %+v", plan)
		case a.Month != nil && (a.Used.ClassA+got.ClassA > a.Month.ClassA || a.Used.ClassB+got.ClassB > a.Month.ClassB):
			t.Fatalf("more than the month allows: %+v", plan)
		case after-before > *a.AllowedUSD+1e-9 || math.Abs(plan.CostUSD-(after-before)) > 1e-9:
			t.Fatalf("costs $%v of $%v: %+v", after-before, *a.AllowedUSD, plan)
		case plan.Caps.Reserve == 0 && got.ClassB > 4 || plan.Caps.Reserve > got.ClassB/2:
			t.Fatalf("reserve: %+v", plan)
		}
	})
}

func TestTheReserve(t *testing.T) {
	for n, want := range map[uint64]uint64{0: 0, 3: 0, 100: 25, 10_000: 1000, 300_000: 3000, 1_000_000: 10_000, math.MaxUint64: 10_000} {
		if got := ReserveOf(n); got != want {
			t.Errorf("%d of %d, want %d", got, n, want)
		}
	}
}

func SpentCaps(b store.Budget) Spent { return Spent{b.ClassA, b.ClassB} }
