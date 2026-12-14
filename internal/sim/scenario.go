package sim

import (
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Scenario builds a run from a seed. Everything a scenario varies is drawn
// from that seed, so a seed names one run.
type Scenario struct {
	ID         string
	Name       string
	About      string
	Invariants []string
	Build      func(seed uint64) Config
}

func (sc Scenario) Run(seed uint64) *Result { return NewWorld(sc.Build(seed)).Run() }

// Scenarios lists the catalog in ID order.
func Scenarios() []Scenario {
	return []Scenario{
		{ID: "SC-01", Name: "single-writer-happy-path", About: "one agent on a strong store with no faults: every batch acked, every record read back",
			Invariants: []string{"INV-01", "INV-02", "INV-03", "INV-04", "INV-05"}, Build: happyPath},
		{ID: "SC-03", Name: "ambiguous-commit", About: "lost replies, 500s, 409s and hangs on commit creates, applied or not, with commits held back between segment and create",
			Invariants: []string{"INV-01", "INV-06"}, Build: ambiguousCommit},
		{ID: "SC-04", Name: "delayed-apply", About: "writes that land up to two minutes after their caller timed out, across crashes and takeovers",
			Invariants: []string{"INV-07", "INV-10"}, Build: delayedApply},
		{ID: "SC-05", Name: "takeover-storm", About: "owners crashing and restarting every few seconds, operator takeovers and handoffs racing them",
			Invariants: []string{"INV-07", "INV-11", "INV-13"}, Build: takeoverStorm},
	}
}

// Lookup finds a scenario by ID or name.
func Lookup(key string) (Scenario, bool) {
	for _, sc := range Scenarios() {
		if strings.EqualFold(sc.ID, key) || sc.Name == key {
			return sc, true
		}
	}
	return Scenario{}, false
}

// SimWriter is the writer config scenarios start from: the agent's
// defaults with checkpoints and hints often enough to matter in a short run.
func SimWriter() writer.Config {
	return writer.Config{MaxBatchDelay: 5 * time.Millisecond, IdleProbe: 2 * time.Second, HintEvery: 16, HintInterval: 5 * time.Second, CheckpointEvery: 20, CheckpointInterval: 10 * time.Second}
}

func between(s *Stream, lo, hi int) int { return lo + s.IntN(hi-lo+1) }

func agentNames(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "agent-" + string(rune('a'+i))
	}
	return out
}

// workload draws what every scenario shares: topics, clients and sizes.
func workload(seed uint64, agents int) (Config, *Stream) {
	s := NewEntropy(seed).Stream("scenario/params")
	cg := uint32(between(s, 1, 2))
	cfg := Config{
		Seed:       seed,
		Agents:     agentNames(agents),
		Topics:     []Topic{{Name: "orders", Partitions: uint32(between(s, 1, 4)), CGSize: cg}},
		Writer:     SimWriter(),
		Producers:  between(s, 2, 8),
		Consumers:  between(s, 1, 3),
		Batches:    [2]int{5, between(s, 5, 25)},
		Records:    [2]int{1, between(s, 1, 6)},
		ValueBytes: [2]int{8, between(s, 16, 512)},
		Think:      time.Duration(between(s, 0, 50)) * time.Millisecond,
		Active:     time.Duration(between(s, 10, 20)) * time.Second,
	}
	return cfg, s
}

func happyPath(seed uint64) Config {
	cfg, _ := workload(seed, 1)
	cfg.Strict = true
	return cfg
}

func ambiguousCommit(seed uint64) Config {
	cfg, s := workload(seed, between(NewEntropy(seed).Stream("scenario/agents"), 1, 2))
	for _, k := range []FaultKind{LostReply, ErrorBefore, ErrorAfter, ConflictBefore, ConflictAfter, Hang} {
		if s.Hit(Percent(70)) {
			cfg.Store.Faults.Rules = append(cfg.Store.Faults.Rules, StoreRule{Kind: k, P: Percent(between(s, 2, 20)), Op: store.OpPut, Match: "/log/"})
		}
	}
	cfg.Buggify = Buggify{env.SiteDelayCommit: Percent(between(s, 5, 50)), env.SiteTinyBatches: Percent(between(s, 0, 50))}
	return cfg
}

func delayedApply(seed uint64) Config {
	cfg, s := workload(seed, between(NewEntropy(seed).Stream("scenario/agents"), 2, 3))
	f := &cfg.Store.Faults
	f.MaxApplyDelay = s.Between(10*time.Second, DefaultMaxApplyDelay)
	f.Rules = append(f.Rules, StoreRule{Kind: DelayedApply, P: Percent(between(s, 3, 15)), Op: store.OpPut, Match: "/log/"})
	if s.Hit(Percent(50)) {
		f.Rules = append(f.Rules, StoreRule{Kind: DelayedApply, P: Percent(between(s, 2, 10)), Op: store.OpPut, Match: "seg/"})
	}
	if s.Hit(Percent(50)) {
		f.Rules = append(f.Rules, StoreRule{Kind: LostReply, P: Percent(between(s, 1, 10)), Op: store.OpPut, Match: "/log/"})
	}
	cfg.Buggify = Buggify{env.SiteDelayCommit: Percent(between(s, 0, 30))}
	cfg.Chaos = disruption{crash: 50, takeover: 40, handoff: 10, gap: [2]time.Duration{time.Second, 5 * time.Second}, down: [2]time.Duration{100 * time.Millisecond, 3 * time.Second}}.schedule
	return cfg
}

func takeoverStorm(seed uint64) Config {
	cfg, s := workload(seed, between(NewEntropy(seed).Stream("scenario/agents"), 2, 4))
	cfg.Buggify = Buggify{}
	for _, site := range []string{env.SiteCkptNow, env.SiteIdleProbe, env.SiteHintFail} {
		if s.Hit(Percent(50)) {
			cfg.Buggify[site] = Percent(between(s, 1, 25))
		}
	}
	if s.Hit(Percent(30)) {
		cfg.Store.Faults.Rules = []StoreRule{{Kind: LostReply, P: Percent(between(s, 1, 5)), Op: store.OpPut, Match: "/log/"}}
	}
	cfg.Chaos = disruption{crash: 70, takeover: 20, handoff: 10, gap: [2]time.Duration{300 * time.Millisecond, 3 * time.Second}, down: [2]time.Duration{50 * time.Millisecond, 3 * time.Second}, stay: Percent(20)}.schedule
	return cfg
}

// disruption churns ownership through the active phase: crashing the
// owner of a random group, or asking another agent to take it over, or
// the owner to hand it off. Weights are percents.
type disruption struct {
	crash, takeover, handoff int
	gap, down                [2]time.Duration
	// stay is the chance a crashed agent stays down until the quiet.
	stay Prob
}

func (d disruption) schedule(w *World) {
	s := w.Entropy().Stream("faults/process")
	var parts []format.PartitionRef
	for _, t := range w.cfg.Topics {
		for p := uint32(0); p < t.Partitions; p += max(t.CGSize, 1) {
			parts = append(parts, format.PartitionRef{Topic: t.Name, Partition: p})
		}
	}
	for at := s.Between(d.gap[0], d.gap[1]); at < w.cfg.Active; at += s.Between(d.gap[0], d.gap[1]) {
		ref := parts[s.IntN(len(parts))]
		roll, down, stay, force := s.IntN(100), s.Between(d.down[0], d.down[1]), s.Hit(d.stay), s.Hit(Percent(50))
		other := w.cfg.Agents[s.IntN(len(w.cfg.Agents))]
		w.During(at, func() {
			cg := w.groupOf(ref)
			owner := w.Owner(cg)
			if owner != nil && other == owner.Name() {
				other = w.nextAgent(other)
			}
			switch {
			case roll < d.crash:
				victim := owner
				if victim == nil {
					victim = w.Agent(other)
				}
				victim.Process().Crash()
				if !stay {
					w.During(w.s.Now()+down, victim.Process().Restart)
				}
			case roll < d.crash+d.takeover:
				w.operator.Send(other, Ownership{Topic: ref.Topic, Partition: ref.Partition, Body: writer.TakeOver{}})
			case owner != nil:
				w.operator.Send(owner.Name(), Ownership{Topic: ref.Topic, Partition: ref.Partition, Body: writer.HandOff{Successor: other, Force: force}})
			}
		})
	}
}
