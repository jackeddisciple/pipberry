package sim

import (
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/writer"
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
