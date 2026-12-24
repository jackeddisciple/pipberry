package bench

import (
	"cmp"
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
	Schema int `json:"schema"`
	// Plan is the name of the plan's file. How it looks may be changed there
	// after it was measured.
	Plan string `json:"plan"`
	ID   string `json:"id"`
	Look
	Started     time.Time       `json:"started"`
	Warmup      config.Duration `json:"warmup"`
	Measure     config.Duration `json:"measure"`
	Environment Environment     `json:"environment"`
	// Settings are those of the agents, unless a point has its own.
	Settings map[string]string `json:"settings"`
	Axes     []string          `json:"axes,omitempty"`
	Points   []PointResult     `json:"points"`
}

type PointResult struct {
	Point
	// Model is what the cost model expects of appends, in requests a second.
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

// Start is the result of a plan before anything was measured. The settings are
// those that no point changes. Without load there is no model to compare with.
func Start(p *Plan, env Environment, settings map[string]string, load func(*Point) (cost.Load, error)) (*Result, error) {
	r := &Result{Schema: Schema, Plan: p.Name, ID: p.ID, Look: p.Look, Axes: p.Axes, Started: time.Now().UTC().Truncate(time.Second), Warmup: config.Duration(p.Warmup), Measure: config.Duration(p.Measure), Environment: env, Settings: settings}
	for i := range p.Points {
		at := PointResult{Point: p.Points[i], Runs: []*Run{}}
		if load != nil {
			l, err := load(&p.Points[i])
			if err != nil {
				return nil, err
			}
			at.Model = l.Rates()
		}
		r.Points = append(r.Points, at)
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
	theirs := func(r *Result) int {
		if strings.HasPrefix(r.Environment.Engine, "pipberry") {
			return 0
		}
		return 1
	}
	slices.SortStableFunc(out, func(a, b *Result) int {
		return cmp.Or(cmp.Compare(a.ID, b.ID), cmp.Compare(a.Plan, b.Plan), theirs(a)-theirs(b))
	})
	return out, nil
}
