// Package linear decides whether a recorded history is one a single,
// sequential log could have produced, using Porcupine. It runs after a
// simulation, never inside one: the search uses goroutines and a real clock.
package linear

import (
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/jackeddisciple/pipberry/internal/check/history"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// Budget bounds the check of one partition.
type Budget struct {
	Ops  int
	Time time.Duration
}

var DefaultBudget = Budget{Ops: 2000, Time: 10 * time.Second}

type Verdict uint8

const (
	// Inconclusive is never a pass: the budget ran out first.
	Inconclusive Verdict = iota
	Linearizable
	Violated
)

func (v Verdict) String() string {
	switch v {
	case Linearizable:
		return "linearizable"
	case Violated:
		return "violated"
	default:
		return "inconclusive"
	}
}

// Finding is a broken invariant and the operation whose answer broke it.
type Finding struct {
	Invariant string
	Detail    string
	Op        *history.Op
}

// Partition is what the check of one partition found.
type Partition struct {
	Ref format.PartitionRef
	// Ops count toward linearizability; Checked of them were in the budget.
	Ops, Checked int
	Verdict      Verdict
	Reason       string
	Findings     []Finding
	// Cached reads may be stale: Stale of them were, Stalest by the most.
	Cached, Stale int
	Stalest       time.Duration
	Took          time.Duration
}

type Report struct {
	Partitions []Partition
}

func (r Report) Findings() []Finding {
	var out []Finding
	for _, p := range r.Partitions {
		out = append(out, p.Findings...)
	}
	return out
}

func (r Report) Inconclusive() int { return r.Summary().Inconclusive }

// Summary adds up a report, or several.
type Summary struct {
	Ops          int `json:"operations"`
	Inconclusive int `json:"inconclusive"`
	// Largest is the most operations one partition had, Slowest the longest
	// one took to check.
	Largest int           `json:"largest_partition"`
	Slowest time.Duration `json:"slowest_check_ns"`
	Cached  int           `json:"cached_reads"`
	Stale   int           `json:"stale_reads"`
	Stalest time.Duration `json:"stalest_ns"`
}

func (r Report) Summary() Summary {
	var s Summary
	for _, p := range r.Partitions {
		one := Summary{Ops: p.Ops, Largest: p.Ops, Slowest: p.Took, Cached: p.Cached, Stale: p.Stale, Stalest: p.Stalest}
		if p.Verdict == Inconclusive {
			one.Inconclusive = 1
		}
		s.Add(one)
	}
	return s
}

func (s *Summary) Add(o Summary) {
	s.Ops += o.Ops
	s.Inconclusive += o.Inconclusive
	s.Largest = max(s.Largest, o.Largest)
	s.Slowest = max(s.Slowest, o.Slowest)
	s.Cached += o.Cached
	s.Stale += o.Stale
	s.Stalest = max(s.Stalest, o.Stalest)
}

// Check judges each partition of a history, in the order of its calls, by
// itself.
func Check(ops []*history.Op, b Budget) Report {
	var rep Report
	for _, part := range history.Split(ops) {
		p, start := Partition{Ref: part.Ref}, time.Now()
		p.fresh(part.Ops, b)
		p.cached(part.Ops)
		p.Took = time.Since(start)
		rep.Partitions = append(rep.Partitions, p)
	}
	return rep
}

// settled is the operations that must be linearizable. The rest say nothing:
// a failed operation had no effect, and a read nobody answered saw none.
func settled(all []*history.Op) []*history.Op {
	var ops []*history.Op
	for _, o := range all {
		switch {
		case o.Outcome == history.Failed, o.Kind == history.Read && (!o.Fresh || o.Outcome == history.Pending):
		default:
			ops = append(ops, o)
		}
	}
	return ops
}

// fresh checks INV-03: first by the rules, over all of it, then by a search
// for an order as far as the budget goes.
func (p *Partition) fresh(all []*history.Op, b Budget) {
	ops := settled(all)
	p.Ops, p.Checked = len(ops), len(ops)
	if bad, why := refuted(ops); bad != nil {
		p.Verdict = Violated
		p.Findings = append(p.Findings, Finding{Invariant: "INV-03", Op: bad, Detail: why})
		return
	}
	if len(ops) > b.Ops {
		// Every prefix of a linearizable history is linearizable, so a
		// violation in one is real, but a pass says nothing of the rest.
		ops = history.Until(ops, ops[b.Ops].Call.Event-1)
		p.Checked = len(ops)
		p.Reason = fmt.Sprintf("only the first %d of %d operations fit the budget", p.Checked, p.Ops)
	}
	deadline := time.Now().Add(b.Time)
	switch search(ops, b.Time) {
	case porcupine.Unknown:
		p.Reason = fmt.Sprintf("no answer for %d operations within %v", p.Checked, b.Time)
	case porcupine.Illegal:
		p.Verdict, p.Reason = Violated, ""
		p.Findings = append(p.Findings, explain(ops, deadline))
	default:
		if p.Checked == p.Ops {
			p.Verdict = Linearizable
		}
	}
}

func search(ops []*history.Op, limit time.Duration) porcupine.CheckResult {
	return order(steps(ops), limit)
}

func order(steps []step, limit time.Duration) porcupine.CheckResult {
	in := make([]porcupine.Operation, len(steps))
	for i, s := range steps {
		in[i] = porcupine.Operation{Input: s, Call: int64(s.op.Call.Event), Return: int64(s.op.Return.Event)}
		if s.op.Outcome == history.Pending {
			in[i].Return = math.MaxInt64
		}
	}
	return porcupine.CheckOperationsTimeout(model, in, limit)
}

// explain finds the first answer no order of the operations so far can
// account for, by bisecting the answers, and says what is wrong with it.
func explain(ops []*history.Op, deadline time.Time) Finding {
	var answered []*history.Op
	for _, o := range ops {
		if o.Outcome == history.OK {
			answered = append(answered, o)
		}
	}
	slices.SortStableFunc(answered, func(a, b *history.Op) int { return int(int64(a.Return.Event) - int64(b.Return.Event)) })
	lo, hi := 0, len(answered)-1
	for lo < hi {
		mid := (lo + hi) / 2
		left := time.Until(deadline)
		if left <= 0 {
			break
		}
		if search(history.Until(ops, answered[mid].Return.Event), left) == porcupine.Illegal {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	bad := answered[hi]
	return Finding{Invariant: "INV-03", Op: bad, Detail: fmt.Sprintf("%s %s from %s, and no order of the operations before it explains that", bad.Client, told(bad, true), bad.Agent)}
}
