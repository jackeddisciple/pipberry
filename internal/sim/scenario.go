package sim

import (
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/scenarios"
)

// Scenario builds a run from a seed. Everything a scenario varies is drawn
// from that seed, so a seed names one run.
type Scenario struct {
	ID         string
	Name       string
	About      string
	Invariants []string
	Build      func(seed uint64) Config
	// Spec, File and Source are the YAML the scenario was read from.
	Spec   *Spec
	File   string
	Source []byte
}

func (sc Scenario) Run(seed uint64) *Result { return NewWorld(sc.Build(seed)).Run() }

// FromSpec makes a scenario from a parsed file.
func FromSpec(sp *Spec, file string, source []byte) Scenario {
	return Scenario{ID: sp.ID, Name: sp.Name, About: sp.About, Invariants: sp.Invariants, Build: sp.Build, Spec: sp, File: file, Source: source}
}

// LoadScenario reads one scenario file, for runs outside the catalog.
func LoadScenario(file string, raw []byte) (Scenario, error) {
	sp, err := ParseSpec(raw)
	if err != nil {
		return Scenario{}, err
	}
	return FromSpec(sp, file, raw), nil
}

var catalog = mustLoadCatalog(scenarios.FS)

// loadCatalog reads every scNN.yaml in fsys, in ID order, and checks each
// file is named after its ID.
func loadCatalog(fsys fs.FS) ([]Scenario, error) {
	names, err := fs.Glob(fsys, "*.yaml")
	if err != nil {
		return nil, err
	}
	slices.Sort(names)
	var out []Scenario
	for _, name := range names {
		raw, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, err
		}
		sc, err := LoadScenario("scenarios/"+name, raw)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if want := "sc" + strings.TrimPrefix(sc.ID, "SC-") + ".yaml"; name != want {
			return nil, fmt.Errorf("%s holds %s, which belongs in %s", name, sc.ID, want)
		}
		if i := slices.IndexFunc(out, func(o Scenario) bool { return o.Name == sc.Name }); i >= 0 {
			return nil, fmt.Errorf("%s and %s share the name %s", out[i].ID, sc.ID, sc.Name)
		}
		out = append(out, sc)
	}
	if len(out) == 0 {
		return nil, errors.New("no scenarios")
	}
	return out, nil
}

func mustLoadCatalog(fsys fs.FS) []Scenario {
	out, err := loadCatalog(fsys)
	if err != nil {
		panic("sim: scenario catalog: " + err.Error())
	}
	return out
}

// Scenarios lists the catalog in ID order.
func Scenarios() []Scenario { return slices.Clone(catalog) }

// Lookup finds a scenario by ID or name.
func Lookup(key string) (Scenario, bool) {
	for _, sc := range catalog {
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
