package server

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

func (a *Agent) startRetention() {
	every := a.cfg.RetentionInterval
	if every <= 0 {
		return
	}
	a.work.Go(func() {
		// Agents that start together do not check together.
		next := time.NewTimer(rand.N(every))
		defer next.Stop()
		for {
			select {
			case <-next.C:
			case <-a.ctx.Done():
				return
			}
			a.enforceRetention()
			next.Reset(every)
		}
	})
}

// enforceRetention trims the groups this agent has open and owns.
func (a *Agent) enforceRetention() {
	open := map[string][]*group{}
	a.mu.Lock()
	for cg, g := range a.groups {
		select {
		case <-g.ready:
		default:
			continue
		}
		if topic, _, err := format.ParseGroupID(cg); err == nil && g.fail == "" {
			open[topic] = append(open[topic], g)
		}
	}
	a.mu.Unlock()
	sem := make(chan struct{}, DefaultOpenParallel)
	var wg sync.WaitGroup
	defer wg.Wait()
	for topic, groups := range open {
		// Asked again each time: trimming by a policy that has since been
		// relaxed would lose records for good.
		res, err := a.DescribeTopic(a.ctx, topic)
		if err != nil || res.Outcome != topics.OK {
			if a.ctx.Err() == nil {
				why := res.Reason
				if err != nil {
					why = err.Error()
				}
				a.log.Warn("retention skips a topic it cannot read", "topic", topic, "reason", why)
			}
			continue
		}
		p := reader.Retain{Ms: res.Topic.RetentionMs, Bytes: res.Topic.RetentionBytes}
		if p == (reader.Retain{}) {
			continue
		}
		for _, g := range groups {
			sem <- struct{}{}
			wg.Go(func() {
				defer func() { <-sem }()
				a.retain(g, p)
			})
		}
	}
}

func (a *Agent) retain(g *group, p reader.Retain) {
	ctx, cancel := context.WithTimeout(a.ctx, a.cfg.OpenTimeout)
	defer cancel()
	out, err := g.writer.Call(ctx, writer.Describe{})
	if err != nil || out.(writer.Status).Phase != "serving" {
		return
	}
	out, err = g.reader.Call(ctx, p)
	if err != nil {
		return
	}
	res := out.(reader.Result)
	if res.Code != core.OK {
		a.log.Warn("retention could not read a group", "cg", g.cg, "code", res.Code.String(), "reason", res.Reason)
		return
	}
	// Sent together, they commit as one record.
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, t := range res.Trims {
		wg.Go(func() {
			out, err := g.writer.Call(ctx, writer.Trim{Topic: t.Topic, Partition: t.Partition, Before: t.LogStart})
			if err != nil {
				return
			}
			tr := out.(writer.TrimResult)
			a.log.Info("retention", "topic", t.Topic, "partition", t.Partition, "before", t.LogStart, "code", tr.Code.String(), "log_start", tr.LogStart, "reason", tr.Reason)
		})
	}
}
