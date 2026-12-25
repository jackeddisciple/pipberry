package soak

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/bench"
	"github.com/jackeddisciple/pipberry/internal/config"
)

// Schema is raised when old readers would misread a result.
const Schema = 1

type Result struct {
	Schema      int               `json:"schema"`
	Started     time.Time         `json:"started"`
	Plan        Plan              `json:"plan"`
	Environment bench.Environment `json:"environment"`
	Settings    map[string]string `json:"settings"`
	// Ran is how long the load lasted. The time the machine slept is not in it.
	Ran   config.Duration `json:"ran"`
	Slept config.Duration `json:"slept"`

	// Of the appends that were sent some are acknowledged, some refused, and of
	// some nobody knows, though Landed of these turned out to be there.
	Sent    uint64          `json:"sent"`
	Acked   uint64          `json:"acked"`
	Refused uint64          `json:"refused"`
	Unclear uint64          `json:"unclear"`
	Landed  uint64          `json:"landed"`
	Latency bench.Histogram `json:"latency"`
	Errors  map[string]int  `json:"errors"`
	// Read is what the consumer group did, and Members how often one of them
	// took over. Reread is what readers found that started at the beginning.
	Read    uint64 `json:"read"`
	Members int    `json:"members"`
	Reread  uint64 `json:"reread"`
	Rereads int    `json:"rereads"`

	// Totals are the counters of all processes, up to when each was last asked
	// before it was killed.
	Totals map[string]float64 `json:"totals"`
	// Findings is what must not happen, the first of all Found.
	Findings []string  `json:"findings"`
	Found    int       `json:"found"`
	Audit    *Audit    `json:"audit"`
	Troubles []Trouble `json:"troubles"`
	Samples  []Sample  `json:"samples"`
}

// Audit is what the verifier said about the bucket in the end.
type Audit struct {
	Complete    bool            `json:"complete"`
	Reason      string          `json:"reason,omitempty"`
	Took        config.Duration `json:"took"`
	Groups      uint64          `json:"groups"`
	Commits     uint64          `json:"commits"`
	Checkpoints uint64          `json:"checkpoints"`
	Segments    uint64          `json:"segments"`
	Consumers   uint64          `json:"consumers"`
	Findings    []string        `json:"findings"`
	Found       int             `json:"found"`
}

// Sample is how things were since the last one.
type Sample struct {
	At      config.Duration `json:"at"`
	Acked   uint64          `json:"acked"`
	Failed  uint64          `json:"failed,omitempty"`
	P50     config.Duration `json:"p50"`
	P99     config.Duration `json:"p99"`
	Slowest config.Duration `json:"slowest"`
	// Behind is how many records the consumer group had not got to.
	Behind    uint64           `json:"behind"`
	Processes map[string]Usage `json:"processes"`
	// Objects are those in the bucket, by what they are for.
	Objects map[string]int  `json:"objects"`
	Bytes   int64           `json:"bytes"`
	Slept   config.Duration `json:"slept,omitempty"`
}

// Usage is what a process has. Resident is what of it is in RAM.
type Usage struct {
	Resident   uint64 `json:"resident"`
	Memory     uint64 `json:"memory"`
	Heap       uint64 `json:"heap"`
	Goroutines uint64 `json:"goroutines"`
}

func typical(all []Usage) Usage {
	return Usage{
		Resident: middle(all, func(u Usage) uint64 { return u.Resident }), Memory: middle(all, func(u Usage) uint64 { return u.Memory }),
		Heap: middle(all, func(u Usage) uint64 { return u.Heap }), Goroutines: middle(all, func(u Usage) uint64 { return u.Goroutines }),
	}
}

func middle[T any](all []T, of func(T) uint64) uint64 {
	v := make([]uint64, len(all))
	for i, a := range all {
		v[i] = of(a)
	}
	if slices.Sort(v); len(v) == 0 {
		return 0
	}
	return v[len(v)/2]
}

// What a soak has to keep to. It was set before the first one ran.
const (
	// ErrorBudget is the share of appends that may fail for good.
	ErrorBudget = 0.001
	// Growth is how much more memory the agent that is never restarted may
	// have in its last hour than in its second, when its cache is full.
	Growth = 0.10
	// growsIn is how long a soak has to be to say anything about that.
	growsIn = 3 * time.Hour
)

// Check is one of the things a soak is for.
type Check struct {
	What, Allowed, Got string
	OK                 bool
}

// alerts are those that no trouble around an agent explains.
var alerts = []string{"impossible_state", "read_after_write_violated", "corrupt_chain", "corrupt_checkpoint", "store_refused", "budget_exhausted"}

// Checks says how it went.
func (r *Result) Checks() []Check {
	failed := r.Refused + r.Unclear
	share := 0.0
	if r.Sent > 0 {
		share = float64(failed) / float64(r.Sent)
	}
	out := []Check{{
		"records lost, doubled, changed or out of order, and everything else that must not happen", "0", fmt.Sprint(r.Found), r.Found == 0 && r.Acked > 0 && r.Read > 0,
	}}
	if a := r.Audit; a == nil {
		out = append(out, Check{"errors the verifier finds in the bucket afterwards", "0", "it did not run", false})
	} else {
		got := fmt.Sprint(a.Found)
		if !a.Complete {
			got += ", and it did not finish: " + a.Reason
		}
		out = append(out, Check{"errors the verifier finds in the bucket afterwards", "0", got, a.Complete && a.Found == 0})
	}
	out = append(out, Check{"appends that fail for good", percent(ErrorBudget), fmt.Sprintf("%s (%d of %d)", percent(share), failed, r.Sent), r.Sent > 0 && share <= ErrorBudget})
	raised := 0.0
	for _, a := range alerts {
		raised += r.Totals["alerts "+a]
	}
	out = append(out, Check{"alerts of agents that trouble does not explain", "0", fmt.Sprint(raised), raised == 0})
	early, late, ok := r.memory()
	if !ok {
		return append(out, Check{"growth of the agent that is never restarted", "10%", "takes 3 hours to say", true})
	}
	grown := func(what string, of func(Usage) uint64) Check {
		was, is := float64(of(early)), float64(of(late))
		return Check{what, percent(Growth), percent(is/max(was, 1) - 1), was > 0 && is <= was*(1+Growth)}
	}
	return append(out,
		grown("growth of the memory of the agent that is never restarted, from its second hour to its last", func(u Usage) uint64 { return u.Memory }),
		grown("growth of its goroutines", func(u Usage) uint64 { return u.Goroutines }))
}

// OK is that it kept to all of it.
func (r *Result) OK() bool {
	return !slices.ContainsFunc(r.Checks(), func(c Check) bool { return !c.OK })
}

// memory is what the witness had in its second hour and in its last.
func (r *Result) memory() (early, late Usage, ok bool) {
	if r.Ran.D() < growsIn {
		return early, late, false
	}
	during := func(from, to time.Duration) Usage {
		var all []Usage
		for _, s := range r.Samples {
			if u, up := s.Processes[agentName(witness)]; up && s.At.D() > from && s.At.D() <= to {
				all = append(all, u)
			}
		}
		return typical(all)
	}
	return during(time.Hour, 2*time.Hour), during(r.Ran.D()-time.Hour, r.Ran.D()), true
}

func percent(v float64) string {
	s := fmt.Sprintf("%.3f", v*100)
	return strings.TrimRight(strings.TrimRight(s, "0"), ".") + "%"
}

// Write replaces the file at path at once.
func (r *Result) Write(path string) error {
	raw, err := json.MarshalIndent(r, "", " ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	part := path + ".part"
	if err := os.WriteFile(part, append(raw, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(part, path)
}

// Read reads what Write wrote.
func Read(path string) (*Result, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var r Result
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if r.Schema != Schema {
		return nil, fmt.Errorf("%s has schema %d, not %d", path, r.Schema, Schema)
	}
	return &r, nil
}
