package campaign

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check/linear"
)

// Release is the campaigns that ran before a version came out.
type Release struct {
	Version string
	Reports []*Report
}

// ReadReleases reads <dir>/<version>/*.json, newest version first.
func ReadReleases(dir string) ([]Release, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*", "*.json"))
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("campaign: no reports in %s/<version>/", dir)
	}
	by := map[string]*Release{}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		r := &Report{}
		if err := json.Unmarshal(raw, r); err != nil {
			return nil, fmt.Errorf("campaign: %s: %w", f, err)
		}
		v := filepath.Base(filepath.Dir(f))
		if by[v] == nil {
			by[v] = &Release{Version: v}
		}
		if err := by[v].add(r); err != nil {
			return nil, fmt.Errorf("campaign: %s: %w", f, err)
		}
	}
	return slices.SortedFunc(func(yield func(Release) bool) {
		for _, r := range by {
			if !yield(*r) {
				return
			}
		}
	}, func(a, b Release) int { return slices.Compare(numbers(b.Version), numbers(a.Version)) }), nil
}

func numbers(version string) []int {
	var out []int
	for n := range strings.SplitSeq(version, ".") {
		i, _ := strconv.Atoi(n)
		out = append(out, i)
	}
	return out
}

func (rel *Release) add(r *Report) error {
	switch {
	case r.Build.Commit == "" || r.Build.Dirty:
		return fmt.Errorf("it ran code that no commit holds")
	case r.Plan.Plant != "":
		return fmt.Errorf("%s was planted", r.Plan.Plant)
	}
	for _, x := range rel.Reports {
		if x.Build.Commit != r.Build.Commit {
			return fmt.Errorf("it ran %s, and others of the same release %s", r.Build.Commit, x.Build.Commit)
		}
		if x.plan() == r.plan() && x.Plan.Shard == r.Plan.Shard {
			return fmt.Errorf("shard %s of the same campaign is there twice", r.Plan.Shard)
		}
	}
	rel.Reports = append(rel.Reports, r)
	return nil
}

// plan is what the shards of one campaign have in common.
func (r *Report) plan() string {
	return fmt.Sprint(r.Plan.Scenarios, r.Plan.Seeds, r.Plan.From, r.Plan.Changes)
}

func (r *Report) title() string {
	name := "every scenario"
	if len(r.Scenarios) == 1 {
		name = r.Scenarios[0].ID + " " + r.Scenarios[0].Name
	}
	if r.Plan.Changes != "" {
		name += ", `" + r.Plan.Changes + "`"
	}
	return name
}

// again is the command that has to give the same digest, on any machine.
func (r *Report) again() string {
	which := "all"
	if len(r.Scenarios) == 1 {
		which = r.Scenarios[0].ID
	}
	cmd := fmt.Sprintf("pipberry sim campaign --scenario %s --seeds %d", which, r.Plan.Seeds)
	if r.Plan.From != 0 {
		cmd += fmt.Sprintf(" --from %d", r.Plan.From)
	}
	if r.Plan.Shard != "1/1" {
		cmd += " --shard " + r.Plan.Shard
	}
	if r.Plan.Changes != "" {
		cmd += " " + r.Plan.Changes
	}
	return cmd + " --expect-digest " + r.Digest
}

// sum adds up reports as if one campaign had run all of it.
func sum(rs []*Report) *Report {
	out := &Report{}
	scenarios, covered := map[string]*ScenarioSummary{}, map[string]*Coverage{}
	for _, r := range rs {
		out.Seeds += r.Seeds
		out.Failed += r.Failed
		out.Verified += r.Verified
		out.Damaged += r.Damaged
		out.Events += r.Events
		out.Faults += r.Faults
		out.Takeovers += r.Takeovers
		out.History.Add(r.History)
		out.Seconds += r.Seconds * float64(r.Plan.Parallel)
		out.Failures = append(out.Failures, r.Failures...)
		for _, s := range r.Scenarios {
			t := scenarios[s.ID]
			if t == nil {
				t = &ScenarioSummary{ID: s.ID, Name: s.Name}
				scenarios[s.ID] = t
			}
			t.Seeds += s.Seeds
			t.Failed += s.Failed
			t.Events += s.Events
			t.Faults += s.Faults
			t.Takeovers += s.Takeovers
		}
		for _, c := range r.Coverage {
			d := covered[c.Feature]
			if d == nil {
				d = &Coverage{Feature: c.Feature}
				covered[c.Feature] = d
			}
			d.Seeds += c.Seeds
			d.Times += c.Times
		}
	}
	for _, id := range slices.Sorted(maps.Keys(scenarios)) {
		out.Scenarios = append(out.Scenarios, *scenarios[id])
	}
	for _, f := range slices.Sorted(maps.Keys(covered)) {
		out.Coverage = append(out.Coverage, *covered[f])
	}
	return out
}

// Doc is the published page: a function of the raw reports and nothing else.
func Doc(rs []Release) string {
	var b strings.Builder
	b.WriteString(`# Simulation campaigns

A campaign runs clusters by the thousand. A seed decides what each of them does, what goes wrong and
when. All 16 [invariants](../simulation.md#checks) are checked in every run, and the bucket that some
leave behind goes to the [verifier](../verifier.md), which shares no code with the engine. This is
what ran before each release.

Generated from the raw reports in ` + "`docs/evidence/campaigns/` by `make campaign-evidence`" + `. Do not edit by hand.
`)
	for i, rel := range rs {
		if i == 0 {
			rel.write(&b)
			continue
		}
		if i == 1 {
			b.WriteString("\n## Earlier releases\n\n| Release | Commit | Seeds | Failed | Buckets audited | With findings | Events | Store faults |\n|---|---|---:|---:|---:|---:|---:|---:|\n")
		}
		all := sum(rel.Reports)
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s |\n", rel.Version, commit(rel.Reports[0]), group(all.Seeds), group(all.Failed), group(all.Verified), group(all.Damaged), group(all.Events), group(all.Faults))
	}
	b.WriteString(`
## What this does not show

- A seed that finds nothing says so about one run. How many seeds it takes to find a mistake that is
  there is in the [bug zoo](bug-zoo.md). One that shows up in fewer than one run in a million can still
  be in there.
- The code under test is the real one, but the store, the network and the clocks are simulated. What
  real stores do is in the [provider matrix](providers.md), what real processes do in the
  [soak](b15-soak.md).
`)
	return b.String()
}

func (rel Release) write(b *strings.Builder) {
	all := sum(rel.Reports)
	fmt.Fprintf(b, "\n## %s\n\n", rel.Version)
	if all.Failed == 0 {
		fmt.Fprintf(b, "**No seed of %s broke an invariant**", group(all.Seeds))
	} else {
		fmt.Fprintf(b, "**%s of %s failed**", seeds(all.Failed), group(all.Seeds))
	}
	fmt.Fprintf(b, ", and the verifier found damage in %s of %s buckets.\nAll of it ran commit %s\non %s, for %s core hours.\n",
		cmp.Or(strings.TrimPrefix(group(all.Damaged), "0"), "none"), group(all.Verified), commit(rel.Reports[0]), machines(rel.Reports), group(int(all.Seconds/3600+0.5)))
	if all.Failed > 0 {
		b.WriteString("\n")
		for _, f := range all.Failures {
			fmt.Fprintf(b, "- %s seed %d: %s %s\n", f.Scenario, f.Seed, f.Invariant, f.Detail)
		}
	}

	b.WriteString("\n| Campaign | Seeds | Failed | Buckets audited | Events | Store faults | Takeovers | Operations judged |\n|---|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, shards := range rel.campaigns() {
		c := sum(shards)
		ran := group(c.Seeds)
		if planned := shards[0].Plan.Seeds; planned != c.Seeds {
			ran += " of " + group(planned)
		}
		fmt.Fprintf(b, "| %s | %s | %s | %s | %s | %s | %s | %s |\n", shards[0].title(), ran, group(c.Failed), group(c.Verified), group(c.Events), group(c.Faults), group(c.Takeovers), group(c.History.Ops))
	}
	b.WriteString("\n" + judged(all.History) + "\n")

	if len(all.Scenarios) > 1 {
		b.WriteString("\n### Each scenario\n\n| Scenario | Seeds | Failed | Events | Store faults | Takeovers |\n|---|---:|---:|---:|---:|---:|\n")
		for _, s := range all.Scenarios {
			fmt.Fprintf(b, "| %s %s | %s | %s | %s | %s | %s |\n", s.ID, s.Name, group(s.Seeds), group(s.Failed), group(s.Events), group(s.Faults), group(s.Takeovers))
		}
	}
	if len(all.Coverage) > 0 {
		b.WriteString("\n### What they went through\n\nMost seeds have a part of this on and none has all of it. What each does is in\n[faults and chaos](../simulation.md#faults-and-chaos) and [buggify](../simulation.md#buggify).\n\n| Fault or workload | Seeds with it | Times it struck |\n|---|---:|---:|\n")
		for _, c := range all.Coverage {
			fmt.Fprintf(b, "| `%s` | %s | %s |\n", c.Feature, group(c.Seeds), strings.TrimPrefix(group(c.Times), "0"))
		}
	}
	b.WriteString("\n### Run it again\n\nA seed does the same on every machine. So whoever checks out that commit and runs one of these lines has\nto get the same digest, which is a hash over the trace of every run:\n\n```sh\n")
	for _, shards := range rel.campaigns() {
		for _, r := range shards {
			b.WriteString(r.again() + "\n")
		}
	}
	b.WriteString("```\n")
}

func (rel Release) campaigns() [][]*Report {
	by := map[string][]*Report{}
	for _, r := range rel.Reports {
		by[r.plan()] = append(by[r.plan()], r)
	}
	out := slices.Collect(maps.Values(by))
	for _, shards := range out {
		slices.SortFunc(shards, func(a, b *Report) int { return cmp.Compare(a.Plan.Shard, b.Plan.Shard) })
	}
	slices.SortFunc(out, func(a, b []*Report) int {
		x, y := a[0].title(), b[0].title()
		return cmp.Or(cmp.Compare(b[0].Plan.Seeds, a[0].Plan.Seeds), cmp.Compare(len(x), len(y)), cmp.Compare(x, y))
	})
	return out
}

func judged(h linear.Summary) string {
	s := fmt.Sprintf("The history of every partition was checked for being linearizable, %s appends and fresh reads in all.", group(h.Ops))
	if h.Inconclusive > 0 {
		s += fmt.Sprintf("\nThe checker ran out of time on %s of the partitions.", group(h.Inconclusive))
	}
	if h.Cached > 0 {
		s += fmt.Sprintf("\nCached reads promise less: %s of %s missed something that had been acknowledged, for\n%d ms of simulated time at most.", group(h.Stale), group(h.Cached), (h.Stalest + time.Millisecond - 1).Milliseconds())
	}
	return s
}

func commit(r *Report) string {
	return fmt.Sprintf("[`%.7s`](https://github.com/jackeddisciple/pipberry/commit/%s)", r.Build.Commit, r.Build.Commit)
}

func machines(rs []*Report) string {
	var out []string
	for _, r := range rs {
		m := fmt.Sprintf("machines with %d cores (%s/%s, %s)", r.Machine.CPUs, r.Machine.OS, r.Machine.Arch, r.Machine.Go)
		if r.Machine.CI {
			m = "runners of GitHub Actions" + strings.TrimPrefix(m, "machines")
		}
		if !slices.Contains(out, m) {
			out = append(out, m)
		}
	}
	return strings.Join(out, " and ")
}

func seeds(n int) string {
	if n == 1 {
		return "1 seed"
	}
	return group(n) + " seeds"
}

func group[T int | uint64](n T) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
