package soak

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/bench"
	"github.com/jackeddisciple/pipberry/internal/config"
)

// kinds is what each kind of trouble is, in the order of the report.
func (p Plan) kinds() [][2]string {
	lease := p.Lease.D()
	return [][2]string{
		{Kill, fmt.Sprintf("An agent or the collector dies at once, and is back at once or up to %v later", 5*lease/2)},
		{Rolling, "All of them but one agent stop and start again, one after another"},
		{Lose, "The store does what one of them asks and no answer gets back"},
		{Hold, fmt.Sprintf("Requests of one of them get to the store %v late, after it gave up on them and others took over", 3*lease/2)},
		{Cut, "One of them does not reach the store"},
		{Slow, fmt.Sprintf("Every answer of the store takes %v longer", (lease / 30).Round(time.Millisecond))},
		{Gone, "Nobody reaches the store"},
	}
}

// Report is a page about a result and its charts by file name. They are in
// the directory charts next to the page.
func (r *Result) Report(source, charts string) (text string, files map[string]string, err error) {
	p := r.Plan
	var b strings.Builder
	say := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	rate, partitions := 0.0, 0
	for _, s := range p.Streams {
		rate, partitions = rate+s.Rate, partitions+s.Partitions
	}

	say("# B-15: %s of load and trouble\n", hours(r.Ran.D()))
	say("Do records survive a day in which something goes wrong every few minutes, and does anything pile up?\n")
	say("%d agents and a collector shared a bucket for %s, all processes of their own. Writers appended %s records a", p.Agents, hours(r.Ran.D()), figure(rate))
	say("second to %d partitions, a consumer group read them as they came, and every %v another reader started", partitions, short(p.Cold.D()))
	say("over from the beginning of a partition. Every %v something went wrong, %d times in all. Each record says", short(p.Every.D()), len(r.Troubles))
	say("who wrote it and which it is, so every reader can tell if one that was acknowledged is missing, there")
	say("twice, changed, somewhere else or in another order.\n")
	say("Generated from `%s` by `make soak-report`. Do not edit by hand. What is allowed was", source)
	say("set before it ran.\n")
	say("| | Allowed | Got | |\n|---|---:|---:|---|")
	for _, c := range r.Checks() {
		say("| %s | %s | %s | %s |", upper(c.What), c.Allowed, c.Got, map[bool]string{true: "✓", false: "**failed**"}[c.OK])
	}
	if len(r.Findings) > 0 {
		say("\nWhat it found, the first %d of %d:\n", len(r.Findings), r.Found)
		for _, f := range r.Findings {
			say("- `%s`", strings.ReplaceAll(first(f), "`", "'"))
		}
	}

	say("\n## Load\n")
	say("| Topic | Partitions | Per group | Writers to each | Records a second | Bytes each |\n|---|---:|---:|---:|---:|---:|")
	for _, s := range p.Streams {
		say("| %s | %d | %d | %d | %s | %s to %s |", s.Topic, s.Partitions, s.CGSize, s.Writers, figure(s.Rate), count(uint64(s.Min)), count(uint64(s.Max)))
	}
	say("\n%s records were sent and %s acknowledged. Half of them took %v, 99%% at most %v, and the slowest", count(r.Sent), count(r.Acked), short(r.Latency.Quantile(0.5)), short(r.Latency.Quantile(0.99)))
	say("%v, from when they were due and with all retries.", short(r.Latency.Max()))
	if r.Unclear == 0 {
		say("The writers learned what became of every one.")
	} else {
		say("What became of %s of them the writers never learned, and %s of those turned out to be in the log, once.", count(r.Unclear), count(r.Landed))
	}
	say("The group read %s records with %s changes of its members, and those who started over %s in %s goes.", count(r.Read), count(uint64(r.Members)), count(r.Reread), count(uint64(r.Rereads)))

	say("\n## Trouble\n")
	say("The slowest append is that of all that were due from one trouble to the next.\n")
	say("| | | Times | Slowest append, median | At worst |\n|---|---|---:|---:|---:|")
	for _, k := range p.kinds() {
		var slowest []config.Duration
		for _, t := range r.Troubles {
			if t.Kind == k[0] {
				slowest = append(slowest, t.Slowest)
			}
		}
		if slices.Sort(slowest); len(slowest) > 0 {
			say("| %s | %s | %d | %v | %v |", upper(k[0]), k[1], len(slowest), short(slowest[len(slowest)/2].D()), short(slowest[len(slowest)-1].D()))
		}
	}
	total := func(name string) string { return count(uint64(r.Totals[name])) }
	say("\nAgents took groups over %s times from one that was gone and %s times by agreement. %s requests to the", total("groups got by takeover"), total("groups got by handoff"), total("requests unclear"))
	say("store had an unclear outcome. %s commits were found to be in by reading them back, and %s times an", total("commits readback_ours"), total("commits fenced"))
	say("agent learned from the log that a group was no longer its own.")

	files = map[string]string{}
	at := make([]float64, len(r.Samples))
	for i, s := range r.Samples {
		at[i] = s.At.D().Hours()
	}
	chart := func(name, title string, format func(float64) string, all ...bench.Line) error {
		svg, err := bench.Lines(title, at, all, format)
		if err != nil {
			return err
		}
		files[name] = svg
		say("![%s](%s/%s)\n", title, charts, name)
		return nil
	}
	of := func(name string, value func(*Sample) float64) bench.Line {
		l := bench.Line{Name: name}
		for i := range r.Samples {
			l.Values = append(l.Values, value(&r.Samples[i]))
		}
		return l
	}

	say("\n## Memory\n")
	say("All the Go runtime has from the system. Agent %s is never restarted, and its cache of %s fills up in the", agentName(witness), r.Settings["read.cache"])
	say("first hours. The others start anew every now and then.\n")
	memory := func(name string) func(*Sample) float64 {
		return func(s *Sample) float64 {
			if u, up := s.Processes[name]; up && u.Memory > 0 {
				return float64(u.Memory) / (1 << 20)
			}
			return math.NaN()
		}
	}
	names := []string{agentName(witness) + ", never restarted"}
	lines := []bench.Line{of(names[0], memory(agentName(witness)))}
	for i := 1; i < p.Agents; i++ {
		lines = append(lines, of(agentName(i), memory(agentName(i))))
	}
	lines = append(lines, of(collector, memory(collector)))
	if err := chart("memory.svg", "Memory of the agents and the collector", unit("MiB"), lines...); err != nil {
		return "", nil, err
	}

	say("## Bucket\n")
	say("Records older than %v are trimmed and collected every %v, and with them the commits that nothing", short(p.Retention.D()), short(p.Collect.D()))
	say("needs any more. The offsets a consumer group commits are a chain that nothing prunes yet.\n")
	objects := func(kind string) func(*Sample) float64 {
		return func(s *Sample) float64 {
			if len(s.Objects) == 0 {
				return math.NaN()
			}
			return float64(s.Objects[kind])
		}
	}
	if err := chart("bucket.svg", "Objects in the bucket", unit(""), of("commits", objects("commits")), of("segments", objects("segments")), of("offsets of the group", objects("offsets")), of("others", objects("other"))); err != nil {
		return "", nil, err
	}

	say("| After | Memory of %s | Goroutines of %s | Commits | Segments | Offsets | MiB | Group behind by | p50 | p99 |\n|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|", agentName(witness), agentName(witness))
	for _, s := range r.rows(12) {
		u := s.Processes[agentName(witness)]
		bucket := "? | ? | ? | ?"
		if len(s.Objects) > 0 {
			bucket = fmt.Sprintf("%s | %s | %s | %s", count(uint64(s.Objects["commits"])), count(uint64(s.Objects["segments"])), count(uint64(s.Objects["offsets"])), figure(float64(s.Bytes)/(1<<20)))
		}
		say("| %s | %s MiB | %d | %s | %s | %v | %v |", hours(s.At.D()), figure(float64(u.Memory)/(1<<20)), u.Goroutines, bucket, count(s.Behind), short(s.P50.D()), short(s.P99.D()))
	}
	say("\nThe collector deleted %s trimmed segments, %s that no commit names, and %s old commits and checkpoints.", total("deleted trimmed"), total("deleted orphan"), total("deleted pruned"))

	if a := r.Audit; a != nil {
		say("\n## Audit\n")
		say("`pipberry-verify --deep` shares no code with the engine. It read %s commits, %s checkpoints and %s", count(a.Commits), count(a.Checkpoints), count(a.Segments))
		say("segments of %d groups and the offsets of %d consumers in %v, and found %s.", a.Groups, a.Consumers, short(a.Took.D()), cmp.Or(map[bool]string{true: "nothing wrong"}[a.Found == 0], fmt.Sprintf("%d errors", a.Found)))
		for _, f := range a.Findings {
			say("\n- `%s`", f)
		}
	}

	e := r.Environment
	say("\n## Where it ran\n")
	say("%s, %d cores, %s GiB, %s, %s, from %s on, with %s%s and 5 processes of", e.Machine, e.Cores, figure(e.Memory), e.System, e.Go, r.Started.Format("2 January 2006 15:04 UTC"), e.Store, where(e.Where))
	say("Pipberry on the same machine. %s, seed %d. A request that has nothing to do takes %v.", upper(e.Engine), p.Seed, short(e.RoundTrip.D()))
	if r.Slept > 0 {
		say("The machine slept for %s in between, which does not count.", hours(r.Slept.D()))
	}
	say("`make soak` runs it again.")
	return b.String(), files, nil
}

// rows are samples about as far apart from each other as they can be.
func (r *Result) rows(n int) []*Sample {
	var out []*Sample
	for i := 1; i <= n; i++ {
		at := r.Ran * config.Duration(i) / config.Duration(n)
		j, _ := slices.BinarySearchFunc(r.Samples, at, func(s Sample, at config.Duration) int { return cmp.Compare(s.At, at) })
		if j = min(j, len(r.Samples)-1); j >= 0 && (len(out) == 0 || out[len(out)-1] != &r.Samples[j]) {
			out = append(out, &r.Samples[j])
		}
	}
	return out
}

func where(s string) string {
	if s == "" {
		return ""
	}
	return " (" + s + ")"
}

func hours(d time.Duration) string {
	if d < time.Hour {
		return short(d.Round(time.Second))
	}
	n := figure(d.Hours())
	if n == "1" {
		return "1 hour"
	}
	return n + " hours"
}

func short(d time.Duration) string {
	to := 100 * time.Microsecond
	switch {
	case d >= 10*time.Second:
		to = 100 * time.Millisecond
	case d >= time.Second:
		to = 10 * time.Millisecond
	}
	s := d.Round(to).String()
	if strings.HasSuffix(s, "m0s") {
		s = s[:len(s)-2]
	}
	if strings.HasSuffix(s, "h0m") {
		s = s[:len(s)-2]
	}
	return s
}

func unit(name string) func(float64) string {
	return func(v float64) string {
		s := count(uint64(v))
		if v >= 10_000 {
			s = figure(v/1000) + "k"
		}
		if name != "" && v > 0 {
			s += " " + name
		}
		return s
	}
}

func figure(v float64) string {
	prec := 1
	if v >= 100 {
		prec = 0
	}
	s := strconv.FormatFloat(v, 'f', prec, 64)
	return strings.TrimSuffix(s, ".0")
}

// count groups the digits of large numbers.
func count(n uint64) string {
	s := strconv.FormatUint(n, 10)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

func upper(s string) string { return strings.ToUpper(s[:1]) + s[1:] }

func first(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}
