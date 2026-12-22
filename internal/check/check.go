// Package check judges simulated runs. The simulator checks what it can see
// while a run goes on; Run adds what only the clients' history shows.
package check

import (
	"cmp"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/check/linear"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

// NeedsHistory reports whether it can take a run's history to see inv break.
func NeedsHistory(inv string) bool { return inv == "INV-03" || inv == "INV-04" }

// Run runs w and checks its history. What the history breaks joins the
// result's violations, in the order the clients could have noticed.
func Run(w *sim.World) (*sim.Result, linear.Report) {
	r := w.Run()
	rep := linear.Check(r.History, linear.DefaultBudget)
	for _, f := range rep.Findings() {
		r.Violations = append(r.Violations, sim.Violation{Invariant: f.Invariant, Detail: f.Detail, At: f.Op.Return.At, Event: f.Op.Return.Event})
	}
	slices.SortStableFunc(r.Violations, func(a, b sim.Violation) int { return cmp.Compare(a.Event, b.Event) })
	return r, rep
}
