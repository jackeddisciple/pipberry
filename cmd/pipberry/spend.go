package main

import (
	"cmp"
	"fmt"
	"time"

	"github.com/jackeddisciple/pipberry/internal/bench/cost"
	"github.com/jackeddisciple/pipberry/internal/budget"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// errand is what a command is about to do on a store: who bills for it, and
// the least it will send as far as anyone can tell.
type errand struct {
	profile *store.Profile
	bucket  string
	limits  config.Budget
	needs   budget.Spent
	// about says what needs stands for.
	about string
}

// perRun are the caps of the config, or none for a store the budget is off
// for.
func perRun(b config.Budget, local bool) (caps budget.Spent, on bool) {
	if !b.Enabled.For(local) {
		return budget.Spent{}, false
	}
	return budget.Spent{ClassA: uint64(max(b.PerRunClassA, 0)), ClassB: uint64(max(b.PerRunClassB, 0))}, true
}

// agree says what the errand needs and what it may send at most, or why it
// may not start. Without a budget there is nothing to agree on.
func (c *cli) agree(e errand) (budget.Plan, *budget.Ledger, error) {
	l, err := c.ledger()
	if err != nil {
		return budget.Plan{}, nil, err
	}
	book, err := l.Read()
	if err != nil {
		return budget.Plan{}, nil, err
	}
	caps, _ := perRun(e.limits, false)
	plan, err := budget.Ask{
		Profile: e.profile, Projected: e.needs, Caps: caps, Used: book.Total(l.Month(), e.profile.Provider), Month: book.Limit(e.profile), AllowedUSD: &e.limits.MaxSpendUSD,
	}.Agree()
	if e.about != "" {
		fmt.Fprintf(c.stderr, "%s sends about %d class A and %d class B requests to %s\n", e.about, e.needs.ClassA, e.needs.ClassB, e.profile.Provider)
	}
	if err != nil {
		return plan, nil, exitError{code: 2, msg: "pipberry: " + err.Error()}
	}
	fmt.Fprintf(c.stderr, "caps of this run: %v\n", plan)
	return plan, l, nil
}

// allowance is what an errand on a store somebody bills for may send.
type allowance struct {
	meter *store.Meter
	month *budget.Run
	// close gives back what was booked and not sent.
	close func()
}

func (c *cli) allow(e errand) (*allowance, error) {
	plan, l, err := c.agree(e)
	if err != nil {
		return nil, err
	}
	run, err := l.Start(budget.Key{Provider: e.profile.Provider, Bucket: e.bucket}, plan.Month, plan.Caps.Reserve)
	if err != nil {
		return nil, err
	}
	m := store.NewMeter(plan.Caps).With(run)
	return &allowance{meter: m, month: run, close: func() {
		if err := run.Close(); err != nil {
			fmt.Fprintf(c.stderr, "warning: %v\n", err)
		}
		fmt.Fprintf(c.stderr, "sent to %s: %v\n", e.profile.Provider, m.Usage())
	}}, nil
}

// idleHour is what an agent sends in an hour of doing nothing.
func idleHour(cfg config.Config) budget.Spent {
	l := cost.Load{Agents: 1, Heartbeat: cfg.Liveness.HeartbeatInterval.D(), Listing: cfg.Liveness.ListingInterval.D()}
	return budget.SpentOf(l.Over(time.Hour))
}

// looking is the least that reading a bucket takes: what is in it decides
// the rest, so such a run is capped and not projected.
var looking = budget.Spent{ClassA: 1, ClassB: 1}

func refuseRemote(endpoint string) error {
	return usagef("refusing %s: requests to a non-local endpoint may be billed, pass --allow-spend", cmp.Or(endpoint, "the AWS default endpoint"))
}
