package server

import (
	"context"
	"errors"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/runtime"
)

func (a *Agent) startLiveness() error {
	if a.cfg.Liveness == nil {
		return nil
	}
	cfg := *a.cfg.Liveness
	cfg.Cluster, cfg.Agent = a.cfg.Cluster, a.cfg.Agent
	m, err := liveness.New(cfg)
	if err != nil {
		return err
	}
	live, err := a.rt.Spawn("liveness", m)
	if err != nil {
		return err
	}
	a.mu.Lock()
	a.live = live
	a.mu.Unlock()
	return nil
}

func (a *Agent) liveness() *runtime.Actor {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.live
}

// told runs on the goroutine of the actor that tells, so it only passes on.
func (a *Agent) told(_ string, body any) {
	before := a.meters.told(body)
	switch b := body.(type) {
	case writer.Attempt:
		logAttempt(a.log, b)
	case writer.Standing:
		if b.Phase != before.Phase {
			attrs := []any{"cg", b.CG, "state", b.Phase, "epoch", b.Epoch, "head", b.Head}
			if before.Phase != "" {
				attrs = append(attrs, "was", before.Phase)
			}
			if b.Reason != "" {
				attrs = append(attrs, "reason", b.Reason)
			}
			a.log.Info("group state", attrs...)
		}
	case ownership.Holding:
		if live := a.liveness(); live != nil {
			_ = live.Send(core.Request{Body: b})
		}
	case liveness.Order:
		a.work.Go(func() { a.carryOut(b) })
	}
}

// carryOut does what liveness decided about a group and reports back.
func (a *Agent) carryOut(o liveness.Order) {
	select {
	case a.moving <- struct{}{}:
		defer func() { <-a.moving }()
	case <-a.ctx.Done():
		return
	}
	ctx, cancel := context.WithTimeout(a.ctx, a.cfg.OpenTimeout)
	defer cancel()
	done := liveness.Done{CG: o.CG, Code: core.Unavailable}
	topic, p, err := a.partitionOf(ctx, o.CG)
	if err == nil {
		var res writer.OwnershipResult
		switch o.Action {
		case liveness.Open:
			_, err = a.group(ctx, topic, p)
		case liveness.Check:
			var g *group
			if g, err = a.group(ctx, topic, p); err == nil {
				_ = g.writer.Send(core.Request{Body: writer.Observe{Epoch: o.Epoch}})
			}
		case liveness.Take:
			res, _, err = a.ownership(ctx, topic, p, writer.TakeOver{Spare: o.Spare})
		case liveness.Hand:
			res, _, err = a.ownership(ctx, topic, p, writer.HandOff{Successor: o.Successor, Force: o.Force})
		}
		if err == nil {
			done.Code, done.Owner = res.Code, res.Owner
		}
	}
	if err != nil && a.ctx.Err() == nil {
		a.log.Warn("group did not move", "cg", o.CG, "action", o.Action.String(), "err", err)
	}
	if o.Action == liveness.Take || o.Action == liveness.Hand {
		_ = a.liveness().Send(core.Request{Body: done})
	}
}

// partitionOf names a group by its first partition.
func (a *Agent) partitionOf(ctx context.Context, cg string) (string, uint32, error) {
	topic, index, err := format.ParseGroupID(cg)
	if err != nil {
		return "", 0, err
	}
	rev, err := a.topicFor(ctx, topic, 0)
	if err != nil {
		return "", 0, err
	}
	return topic, index * max(rev.CGSize, 1), nil
}

// redirect improves on the owner the local chain names: that agent may be
// dead by now, and the group may belong here.
func (a *Agent) redirect(ctx context.Context, topic string, p uint32, owner string) liveness.Location {
	live := a.liveness()
	rev, err := a.topicFor(ctx, topic, p)
	if live == nil || err != nil {
		return liveness.Location{Agent: owner}
	}
	out, err := live.Call(ctx, liveness.Locate{CG: rev.Group(p), Owner: owner})
	if err != nil {
		return liveness.Location{Agent: owner}
	}
	return out.(liveness.Location)
}

// Members is what this agent knows of the cluster. Without liveness that is
// only itself.
func (a *Agent) Members(ctx context.Context) (liveness.View, error) {
	live := a.liveness()
	if live == nil {
		return liveness.View{Self: a.cfg.Agent, Agents: []liveness.AgentView{{Agent: a.cfg.Agent, State: liveness.Live}}}, nil
	}
	out, err := live.Call(ctx, liveness.Look{})
	if err != nil {
		return liveness.View{}, err
	}
	return out.(liveness.View), nil
}

// Leave hands every group over to the agent that gets it next and says
// goodbye. The agent still answers and redirects until Close. If ctx ends
// first the others take the rest once the lease runs out, as after a crash.
func (a *Agent) Leave(ctx context.Context) error {
	live := a.liveness()
	if live == nil {
		return nil
	}
	_, err := live.Call(ctx, liveness.Leave{})
	if errors.Is(err, runtime.ErrClosed) {
		return nil
	}
	return err
}
