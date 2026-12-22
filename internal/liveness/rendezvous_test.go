package liveness

import (
	"fmt"
	"slices"
	"testing"

	"pgregory.net/rapid"
)

func names(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	return out
}

func TestWinnerIsTheSameForEveryOrderOfTheSameAgents(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		agents := rapid.SliceOfNDistinct(rapid.StringMatching(`[a-z][a-z0-9-]{0,8}`), 1, 9, rapid.ID[string]).Draw(t, "agents")
		shuffled := rapid.Permutation(agents).Draw(t, "shuffled")
		cg := rapid.StringMatching(`[a-z]{1,8}\.g[0-9]{1,3}`).Draw(t, "cg")
		w := Winner(cg, agents)
		if w != Winner(cg, shuffled) || !slices.Contains(agents, w) {
			t.Fatalf("%s: %q for %v, %q for %v", cg, w, agents, Winner(cg, shuffled), shuffled)
		}
	})
	if w := Winner("orders.g0", nil); w != "" {
		t.Fatalf("nobody is alive, yet %q wins", w)
	}
}

// Only the groups of the agent that left move, and they go to more than one.
func TestAnAgentThatLeavesMovesOnlyItsOwnGroups(t *testing.T) {
	agents := names("agent", 5)
	for _, gone := range agents {
		left := slices.DeleteFunc(slices.Clone(agents), func(a string) bool { return a == gone })
		heirs := map[string]bool{}
		for _, cg := range names("orders.g", 500) {
			before, after := Winner(cg, agents), Winner(cg, left)
			if before != gone && before != after {
				t.Fatalf("%s moved from %s to %s when %s left", cg, before, after, gone)
			}
			if before == gone {
				heirs[after] = true
			}
		}
		if len(heirs) != len(left) {
			t.Fatalf("the groups of %s went to %d of %d agents", gone, len(heirs), len(left))
		}
	}
}

func TestRankOrdersAgentsAsTheyWouldInherit(t *testing.T) {
	left := names("agent-", 6)
	for want := 0; len(left) > 0; want++ {
		w := Winner("orders.g3", left)
		if got := rank("orders.g3", w, names("agent-", 6)); got != want {
			t.Fatalf("%s has rank %d, want %d", w, got, want)
		}
		left = slices.DeleteFunc(left, func(a string) bool { return a == w })
	}
}

func TestGroupsSpreadEvenly(t *testing.T) {
	const groups = 10_000
	for _, n := range []int{2, 3, 5, 16} {
		agents, count := names("agent", n), map[string]int{}
		for _, cg := range names("orders.g", groups) {
			count[Winner(cg, agents)]++
		}
		for _, a := range agents {
			if fair := groups / n; count[a] < fair*85/100 || count[a] > fair*115/100 {
				t.Errorf("%d agents: %s has %d groups, a fair share is %d", n, a, count[a], fair)
			}
		}
	}
}

func BenchmarkWinner(b *testing.B) {
	agents := names("agent", 16)
	for b.Loop() {
		Winner("orders.g17", agents)
	}
}
