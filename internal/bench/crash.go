package bench

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// crashes kills agents while a load runs, and times how long the groups of
// each go without a commit.
type crashes struct {
	agents *Agents
	client *pipberry.Client
	point  *Point

	mu    sync.Mutex
	since map[int]time.Time
	took  Histogram
	n     int
	over  bool
}

// observe takes the first append that arrived after the crash for the sign
// of a new owner. An earlier one may still be from the old.
func (c *crashes) observe(r request, acked time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	group := r.partition / c.point.CGSize
	if at, ok := c.since[group]; ok && r.due.After(at) {
		c.took.Record(acked.Sub(at))
		delete(c.since, group)
	}
}

// run crashes the agent with the most groups at from and every so often
// after that, if it is also back before until.
func (c *crashes) run(ctx context.Context, from, until time.Time) (err error) {
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.over = true; err != nil {
			clear(c.since)
		}
	}()
	every, back := c.point.CrashEvery.D(), c.point.BackAfter.D()
	for at := from; every > 0 && at.Add(back).Before(until); at = at.Add(every) {
		if err := sleepUntil(ctx, at); err != nil {
			return err
		}
		victim, groups, err := c.busiest(ctx)
		if err != nil {
			return err
		}
		if err := c.agents.crash(ctx, victim); err != nil {
			return err
		}
		c.mark(groups, time.Now())
		if err := sleepUntil(ctx, at.Add(back)); err != nil {
			return err
		}
		if err := c.agents.revive(ctx, victim); err != nil {
			return err
		}
	}
	return nil
}

func (c *crashes) mark(groups []int, at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n++
	for _, g := range groups {
		if _, waiting := c.since[g]; !waiting {
			c.since[g] = at
		}
	}
}

func (c *crashes) busiest(ctx context.Context) (*agent, []int, error) {
	owned := map[string][]int{}
	for g := range c.point.Groups() {
		at, err := c.client.DescribePartition(ctx, topic, uint32(g*c.point.CGSize))
		if err != nil {
			return nil, nil, fmt.Errorf("who owns group %d: %w", g, err)
		}
		owned[at.Owner] = append(owned[at.Owner], g)
	}
	up := slices.DeleteFunc(slices.Clone(c.agents.all), func(ag *agent) bool { return !ag.up() })
	most := slices.MaxFunc(up, func(a, b *agent) int { return len(owned[a.id]) - len(owned[b.id]) })
	return most, owned[most.id], nil
}

// pending is true until all crashes are over and their groups are back.
func (c *crashes) pending() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.over || len(c.since) > 0
}

// left are the groups that had no commit since their agent crashed.
func (c *crashes) left() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.since) > 0 {
		return fmt.Errorf("%d groups had no commit since their agent crashed", len(c.since))
	}
	return nil
}
