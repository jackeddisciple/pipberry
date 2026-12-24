package bench

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/bench/cost"
	"github.com/jackeddisciple/pipberry/internal/config"
)

// Schema is raised when old readers would misread a result.
const Schema = 1

// Result is a plan and everything that was measured for it.
type Result struct {
	Schema      int             `json:"schema"`
	ID          string          `json:"id"`
	Title       string          `json:"title"`
	About       string          `json:"about,omitempty"`
	Started     time.Time       `json:"started"`
	Warmup      config.Duration `json:"warmup"`
	Measure     config.Duration `json:"measure"`
	Environment Environment     `json:"environment"`
	// Settings are those of the agents, unless a point has its own.
	Settings map[string]string `json:"settings"`
	Show     []string          `json:"show"`
	Points   []PointResult     `json:"points"`
}

type PointResult struct {
	Point
	// Model is what the cost model expects, in requests a second.
	Model cost.Rates `json:"model"`
	Runs  []*Run     `json:"runs"`
}

// Environment is what else the numbers depend on.
type Environment struct {
	Engine  string  `json:"engine"`
	Go      string  `json:"go"`
	System  string  `json:"system"`
	Machine string  `json:"machine,omitempty"`
	Cores   int     `json:"cores"`
	Memory  float64 `json:"memory_gib,omitempty"`
	// Store is the profile of the object store, and Where says what is known
	// about it otherwise.
	Store string `json:"store"`
	Where string `json:"where,omitempty"`
	// RoundTrip is the median time of a request that has nothing to do.
	RoundTrip config.Duration `json:"round_trip"`
}

// Here describes this machine.
func Here(engine string) Environment {
	machine, memory := hardware()
	return Environment{Engine: engine, Go: runtime.Version(), System: runtime.GOOS + "/" + runtime.GOARCH, Machine: machine, Cores: runtime.NumCPU(), Memory: float64(memory>>20) / 1024}
}

// Start is the result of a plan before anything was measured. cfg is what
// agents run with that no point changes.
func Start(p *Plan, env Environment, cfg config.Config, load func(*Point) (cost.Load, error)) (*Result, error) {
	r := &Result{Schema: Schema, ID: p.ID, Title: p.Title, About: p.About, Show: p.Show, Started: time.Now().UTC().Truncate(time.Second), Warmup: config.Duration(p.Warmup), Measure: config.Duration(p.Measure), Environment: env, Settings: cfg.Settings("write", "read", "liveness", "checkpoint", "retention", "gc")}
	for i := range p.Points {
		l, err := load(&p.Points[i])
		if err != nil {
			return nil, err
		}
		r.Points = append(r.Points, PointResult{Point: p.Points[i], Model: l.Rates(), Runs: []*Run{}})
	}
	return r, nil
}

// Write replaces the file at once, so that a run that is cut short leaves
// what it had.
func (r *Result) Write(path string) error {
	raw, err := json.MarshalIndent(r, "", " ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// ReadResults reads files, and of directories every .json in them.
func ReadResults(paths ...string) ([]*Result, error) {
	var out []*Result
	for _, p := range paths {
		info, err := os.Stat(p)
		if err != nil {
			return nil, err
		}
		files := []string{p}
		if info.IsDir() {
			if files, err = filepath.Glob(filepath.Join(p, "*.json")); err != nil {
				return nil, err
			}
		}
		for _, f := range files {
			raw, err := os.ReadFile(f)
			if err != nil {
				return nil, err
			}
			var r Result
			if err := json.Unmarshal(raw, &r); err != nil {
				return nil, fmt.Errorf("%s: %w", f, err)
			}
			if r.Schema != Schema {
				return nil, fmt.Errorf("%s: schema %d, this version reads %d", f, r.Schema, Schema)
			}
			out = append(out, &r)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no results there")
	}
	slices.SortStableFunc(out, func(a, b *Result) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}
