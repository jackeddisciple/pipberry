package zoo

import (
	"fmt"
	"io"
	"slices"
	"strconv"

	"github.com/jackeddisciple/pipberry/internal/sim"
)

// WriteDoc renders the evidence page. It holds nothing that depends on the
// machine or the day, so the same code gives the same page.
func (r *Report) WriteDoc(w io.Writer) {
	in, out := split(r.Results)
	fmt.Fprintf(w, `# The bug zoo

Twelve protocol mistakes, planted behind a build tag to test the tests. Each is turned on in
the scenario meant to provoke it, and seeds run in order until the simulator has caught it %d
times, by the invariant it is meant to break. "Median" is how many seeds that takes, "worst" the
longest wait, and "fail" how many of all the seeds broke anything. A bug counts as caught if the
median is within %s seeds. The first failure is then
[minimized](../adr/034-minimizing-failures.md).

`, r.Trials, group(r.Limit))
	table(w, in, true)
	if len(out) > 0 {
		fmt.Fprintf(w, `
## Other planted bugs

These cover what the twelve do not: a bug for every remaining invariant, and more ways to break
the ones above.

`)
		table(w, out, false)
	}
	fmt.Fprintf(w, `
## Try it

`+"```sh"+`
make zoo          # measures all of them again and rewrites this page
bin/pipberry-planted sim inspect sim-out/zoo/<bundle>
`+"```"+`

The numbers are a function of the code and the seeds (from %d), not of the machine. `+"`make check`"+`
runs a shorter version, and fails if a bug is not found or does not shrink by 90%%.
`, r.From)
}

func split(rs []Result) (in, out []Result) {
	for _, r := range rs {
		if r.Bug.Zoo != "" {
			in = append(in, r)
		} else {
			out = append(out, r)
		}
	}
	return in, out
}

func table(w io.Writer, rs []Result, numbered bool) {
	head, rule := "| ", "|"
	if numbered {
		head, rule = "| ID | ", "|---|"
	}
	fmt.Fprintf(w, "%sBug | What it does | Breaks | Scenario | Median | Worst | Fail | Events | Minimized | Faults | Nodes |\n", head)
	fmt.Fprintf(w, "%s---|---|---|---|---:|---:|---:|---:|---:|---:|---:|\n", rule)
	var small []int
	for _, r := range rs {
		id := ""
		if numbered {
			id = r.Bug.Zoo + " | "
		}
		fmt.Fprintf(w, "| %s`%s` | %s | %s | %s | ", id, r.Bug.Name, r.Bug.About, r.Bug.Invariant, r.Bug.Scenario)
		if r.Found == 0 {
			fmt.Fprintf(w, "not caught in %s | | | | | | |\n", group(r.Seeds))
			continue
		}
		fmt.Fprintf(w, "%s | %s | %d%% | %s | %s | %d | %d |\n", r.median(), group(r.Worst), (100*r.Failed+r.Seeds/2)/r.Seeds, group(int(r.Before.Events)), group(int(r.After.Events)), r.After.Faults, r.After.Nodes)
		small = append(small, int(r.After.Events))
	}
	if len(small) > 0 {
		slices.Sort(small)
		fmt.Fprintf(w, "\n%d of %d caught. Half of the counterexamples have %d events or fewer, the longest has %d.\n", caught(rs), len(rs), small[(len(small)-1)/2], small[len(small)-1])
	}
}

func caught(rs []Result) int {
	n := 0
	for _, r := range rs {
		if r.OK {
			n++
		}
	}
	return n
}

func (r Result) median() string {
	if !r.OK {
		return "not caught in " + group(r.Median)
	}
	return group(r.Median)
}

func group(n int) string {
	s := strconv.Itoa(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// Pick returns the bugs named by zoo number or name, or a whole set: zoo
// or all.
func Pick(names []string) ([]sim.Plant, error) {
	all := append(Bugs(), Others()...)
	var out []sim.Plant
	for _, n := range names {
		switch n {
		case "zoo":
			out = append(out, Bugs()...)
			continue
		case "all":
			out = append(out, all...)
			continue
		}
		i := slices.IndexFunc(all, func(p sim.Plant) bool { return p.Name == n || p.Zoo != "" && p.Zoo == n })
		if i < 0 {
			return nil, fmt.Errorf("unknown bug %q", n)
		}
		out = append(out, all[i])
	}
	return out, nil
}
