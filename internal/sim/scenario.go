package sim

import (
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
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
