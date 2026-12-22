package sim

import (
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// OperatorConfig is what an operator does to the cluster during the active
// phase, besides the takeovers and handoffs of a disruption.
type OperatorConfig struct {
	// Rolling bounds the gap between rolling restart steps. Each step takes
	// the next agent in turn: its groups are handed off to the agent after
	// it, then it stops and starts again. Zero turns it off.
	Rolling [2]time.Duration
	// Joins agents start late and Leaves agents hand off their groups and
	// stop until the quiet. Neither is ever the first agent.
	Joins, Leaves int
	GC            GCConfig
	Trim          TrimConfig
}

// operate schedules the operator's work for the run.
func (w *World) operate() {
	cfg := w.cfg.Operator
	s := w.e.Stream("operator/plan")
	others := w.cfg.Agents[1:]
	joins := min(cfg.Joins, len(others))
	leaves := min(cfg.Leaves, len(others)-joins)
	for _, name := range others[len(others)-joins:] {
		a, at := w.Agent(name), s.Between(0, w.cfg.Active/2)
		a.p.Crash()
		w.tr.Line("operator", "join").S("agent", name).D("at", at).End()
		w.s.At(at, a.p.Restart)
	}
	for _, name := range others[:leaves] {
		w.During(s.Between(w.cfg.Active/4, w.cfg.Active), func() { w.retire(name, s, true) })
	}
	if cfg.Rolling[1] > 0 {
		i := 0
		for at := s.Between(cfg.Rolling[0], cfg.Rolling[1]); at < w.cfg.Active; at += s.Between(cfg.Rolling[0], cfg.Rolling[1]) {
			name := w.cfg.Agents[i%len(w.cfg.Agents)]
			i++
			w.During(at, func() { w.retire(name, s, false) })
		}
	}
	if cfg.GC.On() {
		w.gc = newGC(w)
		w.gc.start()
	}
	if cfg.Trim.On() {
		w.trims()
	}
}

// retire hands off every group the agent owns to the agent after it, waits
// for them to drain, and stops it: for good when leaving, or for a moment
// in a rolling restart.
func (w *World) retire(name string, s *Stream, leave bool) {
	a := w.Agent(name)
	if !a.p.Up() {
		return
	}
	kind := "roll"
	if leave {
		kind = "leave"
	}
	w.tr.Line("operator", kind).S("agent", name).End()
	drain, down := s.Between(500*time.Millisecond, 2*time.Second), s.Between(100*time.Millisecond, time.Second)
	if w.cfg.LivenessOn() {
		w.leave(a, down, leave)
		return
	}
	successor := w.nextAgent(name)
	for _, ref := range w.groupRefs() {
		if w.Owner(w.groupOf(ref)) == a {
			w.operator.Send(name, Ownership{Topic: ref.Topic, Partition: ref.Partition, Body: writer.HandOff{Successor: successor, Force: true}})
		}
	}
	w.During(w.s.Now()+drain, func() {
		a.p.Crash()
		if !leave {
			w.During(w.s.Now()+down, a.p.Restart)
		}
	})
}

// leave has the agent hand its groups over to whom it thinks best and stops
// it when it is done. It has given up serving by then, so it must stop even
// if the quiet has begun, and is back at once in that case.
func (w *World) leave(a *Agent, down time.Duration, forGood bool) {
	inc := a.p.Incarnation()
	stop := func() {
		if a.p.Incarnation() != inc {
			return
		}
		a.p.Crash()
		switch {
		case w.quiet:
			a.p.Restart()
		case !forGood:
			w.During(w.s.Now()+down, a.p.Restart)
		}
	}
	a.leave(func() { w.s.After(0, stop) })
	w.s.After(leaveTimeout, stop)
}

// leaveTimeout is how long serve gives an agent to hand its groups over.
const leaveTimeout = 10 * time.Second

// groupRefs names each group by its first partition.
func (w *World) groupRefs() []format.PartitionRef {
	var out []format.PartitionRef
	for _, t := range w.topics() {
		for p := uint32(0); p < t.Partitions; p += max(t.CGSize, 1) {
			out = append(out, format.PartitionRef{Topic: t.Name, Partition: p})
		}
	}
	return out
}
