package server

import (
	"strings"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const outOfBudget = store.ReasonBudget + ": what is left is kept for settling commits in flight"

// canSettle reports whether the budget covers appends in hand in this many
// groups.
func (a *Agent) canSettle(groups int) bool {
	if a.cfg.Budget == nil {
		return true
	}
	classA, classB := a.cfg.Budget()
	return store.Settles(classA, classB, groups)
}

// admit takes an append in hand unless the budget might run out before it
// is settled. Once it is answered done has to be called.
func (a *Agent) admit(g *group) (done func(), ok bool) {
	if a.cfg.Budget == nil {
		return func() {}, true
	}
	classA, classB := a.cfg.Budget()
	a.mu.Lock()
	defer a.mu.Unlock()
	busy := a.busy
	if g.appends == 0 {
		busy++
	}
	if !store.Settles(classA, classB, busy) {
		return nil, false
	}
	a.busy = busy
	g.appends++
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if g.appends--; g.appends == 0 {
			a.busy--
		}
	}, true
}

// explain names the budget in a refusal that it caused.
func (a *Agent) explain(code core.Code, reason string) string {
	if code != core.Unavailable || a.cfg.Budget == nil || strings.HasPrefix(reason, store.ReasonBudget) {
		return reason
	}
	if classA, classB := a.cfg.Budget(); classA > 0 && classB > 0 {
		return reason
	}
	return store.ReasonBudget + ": " + reason
}
