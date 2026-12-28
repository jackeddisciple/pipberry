package sim

import (
	"slices"
	"strconv"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Disruption churns ownership through the active phase: it crashes the
// owner of a random group, asks another agent to take the group over, or
// the owner to hand it off. Weights are percents.
type Disruption struct {
	Crash, Takeover, Handoff int
	Every, Down              [2]time.Duration
	// Stay is the chance a crashed agent stays down until the quiet.
	Stay Prob
}

func (d Disruption) On() bool { return d.Every[1] > 0 }

// schedule is kept as a Chaos hook so tests can churn custom worlds.
func (d Disruption) schedule(w *World) {
	s := w.Entropy().Stream("faults/process")
	parts := w.groupRefs()
	for at := s.Between(d.Every[0], d.Every[1]); at < w.cfg.Active; at += s.Between(d.Every[0], d.Every[1]) {
		ref := parts[s.IntN(len(parts))]
		roll, down, stay, force := s.IntN(100), s.Between(d.Down[0], d.Down[1]), s.Hit(d.Stay), s.Hit(Percent(50))
		other := w.cfg.Agents[s.IntN(len(w.cfg.Agents))]
		if !s.Decide("chaos.disrupt", Certain) {
			continue
		}
		w.During(at, func() {
			cg := w.groupOf(ref)
			owner := w.Owner(cg)
			if owner != nil && other == owner.Name() {
				other = w.nextAgent(other)
			}
			switch {
			case roll < d.Crash:
				victim := owner
				if victim == nil {
					victim = w.Agent(other)
				}
				victim.Process().Crash()
				if !stay {
					w.During(w.s.Now()+down, victim.Process().Restart)
				}
			case roll < d.Crash+d.Takeover:
				w.operator.Send(other, Ownership{Topic: ref.Topic, Partition: ref.Partition, Body: writer.TakeOver{}})
			case owner != nil:
				w.operator.Send(owner.Name(), Ownership{Topic: ref.Topic, Partition: ref.Partition, Body: writer.HandOff{Successor: other, Force: force}})
			}
		})
	}
}

// Deaths kill this many agents for good, though never the last one, at
// random in the last three quarters of the active phase.
type Deaths int

func (d Deaths) On() bool { return d > 0 }

func (d Deaths) schedule(w *World) {
	s := w.e.Stream("faults/deaths")
	left := slices.Clone(w.agents)
	for range d {
		i, at := s.IntN(len(left)), s.Between(w.cfg.Active/4, w.cfg.Active)
		if len(left) == 1 {
			return
		}
		a := left[i]
		left = slices.Delete(left, i, i+1)
		if s.Decide("chaos.death", Certain) {
			w.During(at, a.p.Kill)
		}
	}
}

// SplitBrain cuts the cluster in two every so often: agents on each side,
// and each client with its side, while every agent still reaches the
// store. An operator on each side, believing the other dead, takes groups
// over through its own side.
type SplitBrain struct {
	Every, Last [2]time.Duration
}

func (c SplitBrain) On() bool { return c.Every[1] > 0 }

func (c SplitBrain) schedule(w *World) {
	if len(w.cfg.Agents) < 2 {
		return
	}
	s := w.e.Stream("faults/split")
	parts := w.groupRefs()
	for at := s.Between(c.Every[0], c.Every[1]); at < w.cfg.Active; {
		last := s.Between(c.Last[0], c.Last[1])
		cut := 1 + s.IntN(len(w.cfg.Agents)-1)
		order := slices.Clone(w.cfg.Agents)
		for i := len(order) - 1; i > 0; i-- {
			j := s.IntN(i + 1)
			order[i], order[j] = order[j], order[i]
		}
		sides := [2][]string{order[:cut], order[cut:]}
		claims := 1 + s.IntN(3)
		seed := s.Uint64()
		if s.Decide("chaos.split", Certain) {
			w.During(at, func() { w.split(sides, last, claims, parts, seed) })
		}
		at += last + s.Between(c.Every[0], c.Every[1])
	}
}

func (w *World) split(sides [2][]string, last time.Duration, claims int, parts []format.PartitionRef, seed uint64) {
	w.tr.Line("net", "split").S("a", joinNames(sides[0])).S("b", joinNames(sides[1])).End()
	s := w.e.Stream("faults/split/" + strconv.FormatUint(seed, 16))
	for _, a := range sides[0] {
		for _, b := range sides[1] {
			w.net.Partition(a, b, false)
		}
	}
	for _, client := range w.clientNames() {
		other := sides[1-s.IntN(2)]
		for _, a := range other {
			w.net.Partition(client, a, false)
		}
	}
	for i := range claims {
		side := sides[i%2]
		ref := parts[s.IntN(len(parts))]
		agent := side[s.IntN(len(side))]
		w.During(w.s.Now()+s.Between(0, last), func() {
			w.operator.Send(agent, Ownership{Topic: ref.Topic, Partition: ref.Partition, Body: writer.TakeOver{}})
		})
	}
	w.During(w.s.Now()+last, w.net.Heal)
}

func joinNames(names []string) string {
	out := ""
	for i, n := range names {
		if i > 0 {
			out += ","
		}
		out += n
	}
	return out
}

// clientNames are every client's network name, in creation order.
func (w *World) clientNames() []string {
	var out []string
	for _, p := range w.producers {
		out = append(out, p.name)
	}
	for _, c := range w.consumers {
		out = append(out, c.name)
	}
	for _, g := range w.consumerGroups {
		for _, m := range g.members {
			out = append(out, m.name)
		}
	}
	return out
}

// PauseOwner freezes a group's owner just after it sends a commit create,
// for For, and sometimes has another agent take the group over meanwhile.
type PauseOwner struct {
	Every, For [2]time.Duration
	Takeover   Prob
}

func (c PauseOwner) On() bool { return c.Every[1] > 0 }

func (c PauseOwner) schedule(w *World) {
	s := w.e.Stream("faults/pause")
	parts := w.groupRefs()
	for at := s.Between(c.Every[0], c.Every[1]); at < w.cfg.Active; at += s.Between(c.Every[0], c.Every[1]) {
		ref := parts[s.IntN(len(parts))]
		hold, takeover, after := s.Between(c.For[0], c.For[1]), s.Hit(c.Takeover), s.Between(time.Second, 3*time.Second)
		if !s.Decide("chaos.pause", Certain) {
			continue
		}
		w.During(at, func() {
			owner := w.Owner(w.groupOf(ref))
			if owner == nil || owner.p.Paused() {
				return
			}
			w.armPause(owner, w.groupOf(ref), hold)
			if takeover {
				other := w.nextAgent(owner.Name())
				w.During(w.s.Now()+after, func() {
					w.operator.Send(other, Ownership{Topic: ref.Topic, Partition: ref.Partition, Body: writer.TakeOver{}})
				})
			}
		})
	}
}

// armPause pauses a on its next commit create for cg, or after a second
// if it sends none, so a quiet group still gets its stall.
func (w *World) armPause(a *Agent, cg string, hold time.Duration) {
	fired := false
	fire := func() {
		if fired || w.quiet {
			return
		}
		fired = true
		delete(w.pauses, a.Name())
		a.p.Pause()
		w.During(w.s.Now()+hold, a.p.Resume)
	}
	w.pauses[a.Name()] = pauseTrigger{prefix: "cg/" + cg + "/log/", fire: fire}
	w.During(w.s.Now()+time.Second, fire)
}

type pauseTrigger struct {
	prefix string
	fire   func()
}

// sent is the store's hook for every request sent: a commit create from an
// armed owner pauses it right there, with its request on the wire.
func (w *World) sent(lane, op, key string) {
	if op == "delete" {
		w.watch.asking(key)
	}
	t, ok := w.pauses[lane]
	if ok && op == "put" && len(key) > len(t.prefix) && key[:len(t.prefix)] == t.prefix {
		t.fire()
	}
}

// ClockChaos skews each agent's wall clock at boot, gives each a drift, and
// jumps wall clocks now and then.
type ClockChaos struct {
	Skew      [2]time.Duration
	Drift     [2]int
	JumpEvery [2]time.Duration
	Jump      [2]time.Duration
}

func (c ClockChaos) On() bool { return c != ClockChaos{} }

func (c ClockChaos) schedule(w *World) {
	s := w.e.Stream("faults/clock")
	for _, a := range w.agents {
		if skew := s.Between(c.Skew[0], c.Skew[1]); s.Decide("chaos.skew", Certain) && skew != 0 {
			a.p.Jump(skew)
		}
		if ppm := between(s, c.Drift[0], c.Drift[1]); s.Decide("chaos.drift", Certain) && ppm != 0 {
			a.p.Drift(int64(ppm))
		}
	}
	if c.JumpEvery[1] <= 0 {
		return
	}
	for at := s.Between(c.JumpEvery[0], c.JumpEvery[1]); at < w.cfg.Active; at += s.Between(c.JumpEvery[0], c.JumpEvery[1]) {
		a, by := w.agents[s.IntN(len(w.agents))], s.Between(c.Jump[0], c.Jump[1])
		if s.Decide("chaos.jump", Certain) {
			w.During(at, func() { a.p.Jump(by) })
		}
	}
}

// SlowNodes slows a random agent by Factor for For, every so often.
type SlowNodes struct {
	Every, For [2]time.Duration
	Factor     [2]int
}

func (c SlowNodes) On() bool { return c.Every[1] > 0 }

func (c SlowNodes) schedule(w *World) {
	s := w.e.Stream("faults/slow")
	for at := s.Between(c.Every[0], c.Every[1]); at < w.cfg.Active; at += s.Between(c.Every[0], c.Every[1]) {
		a, factor, hold := w.agents[s.IntN(len(w.agents))], between(s, c.Factor[0], c.Factor[1]), s.Between(c.For[0], c.For[1])
		if !s.Decide("chaos.slow", Certain) {
			continue
		}
		w.During(at, func() {
			a.p.Slow(int64(factor))
			w.During(w.s.Now()+hold, func() { a.p.Slow(1) })
		})
	}
}

// Features names every fault, chaos, workload and buggify site a run has
// on, sorted, so a campaign can report which mix a failure needed.
func (c Config) Features() []string {
	var out []string
	add := func(on bool, name string) {
		if on && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	for _, r := range c.Store.Faults.Rules {
		add(r.P > 0, "store."+r.Kind.String())
	}
	for _, w := range c.Store.Faults.Windows {
		add(true, "store."+w.Kind.String())
	}
	add(c.Store.Faults.ThrottleRate > 0, "store.throttle")
	add(c.Budget != (store.Budget{}), "store.budget")
	add(c.Overcommit, "store.overcommit")
	add(c.AllowUnsafe, "store.allow_unsafe")
	add(c.Links.Drop > 0, "net.drop")
	add(c.Links.Dup > 0, "net.dup")
	add(c.Links.Reorder > 0, "net.reorder")
	for _, site := range core.SortedKeys(c.Buggify) {
		add(c.Buggify[site] > 0, "buggify."+site)
	}
	add(c.Disrupt.On(), "chaos.disrupt")
	add(c.Split.On(), "chaos.split_brain")
	add(c.Pause.On(), "chaos.pause")
	add(c.Clocks.On(), "chaos.clocks")
	add(c.Slow.On(), "chaos.slow")
	add(c.Deaths.On(), "chaos.deaths")
	add(c.LivenessOn(), "liveness")
	add(c.Operator.Rolling[1] > 0, "operator.rolling")
	add(c.Operator.Joins > 0, "operator.join")
	add(c.Operator.Leaves > 0, "operator.leave")
	add(c.Operator.GC.On(), "operator.gc")
	add(c.Admin.On(), "workload.admin")
	add(c.Groups > 0, "workload.groups")
	add(c.RateChange > 0, "workload.rate_change")
	add(c.Writer.InlineBytes > 0, "writer.inline")
	add(c.Writer.Shared, "writer.shared")
	add(c.Plant != "", "plant."+c.Plant)
	slices.Sort(out)
	return out
}

// feature is what Features calls that which decides at site.
func feature(site string) string {
	switch site {
	case "chaos.split":
		return "chaos.split_brain"
	case "chaos.death":
		return "chaos.deaths"
	case "chaos.skew", "chaos.drift", "chaos.jump":
		return "chaos.clocks"
	case "producer.rate":
		return "workload.rate_change"
	case "member.crash":
		return "workload.groups"
	default:
		return site
	}
}

// Params summarizes what a seed drew, for reports and bundles.
func (c Config) Params() map[string]any {
	c = c.withDefaults()
	parts := 0
	for _, t := range c.Topics {
		parts += int(t.Partitions)
	}
	return map[string]any{
		"agents": len(c.Agents), "topics": len(c.Topics), "partitions": parts,
		"producers": c.Producers, "consumers": c.Consumers, "groups": c.Groups,
		"active_ms": c.Active.Milliseconds(), "profile": c.Store.Profile.String(), "features": c.Features(),
	}
}
