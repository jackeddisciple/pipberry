package providerlab

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
)

var titles = map[string]string{"minio": "MinIO", "cloudflare-r2": "Cloudflare R2", "aws-s3": "AWS S3"}

func title(r Runs) string {
	t := titles[r.Provider]
	if t == "" {
		t = r.Provider
	}
	if r.Variant != "" {
		t += ", " + r.Variant
	}
	return t
}

var capabilities = []struct {
	name   string
	suites []string
}{
	{"C1 create-if-absent", []string{"PL-01", "PL-02"}},
	{"C1 below quorum", []string{"PL-01Q"}},
	{"C2 read after create", []string{"PL-04", "PL-05"}},
	{"C4 list after create", []string{"PL-06"}},
	{"C5 If-Match", []string{"PL-03"}},
	{"C6 checksum enforced", []string{"PL-12"}},
	{"Lost reply resolved", []string{"PL-07"}},
	{"Late write harmless", []string{"PL-08"}},
	{"Conditional multipart", []string{"PL-09"}},
	{"Delete against create", []string{"PL-10"}},
	{"Stable ETags", []string{"PL-13"}},
	{"Whole log under chaos", []string{"PL-15"}},
}

// table writes rows of cells, the first being the head.
func table(b *strings.Builder, rows [][]string) {
	for i, r := range rows {
		fmt.Fprintf(b, "| %s |\n", strings.Join(r, " | "))
		if i == 0 {
			fmt.Fprintf(b, "|%s\n", strings.Repeat("---|", len(r)))
		}
	}
	b.WriteString("\n")
}

// cell sums the suites of a capability up. Skipped suites were not tested,
// and it says so.
func cell(r Runs, suites []string) string {
	if len(r.Sources) == 0 {
		return "not tested"
	}
	worst, trials := Skipped, uint64(0)
	rank := []Status{Skipped, Pass, Recorded, Inconclusive, Fail}
	for _, id := range suites {
		s, n := r.Status(id)
		if s == Skipped {
			return "not tested"
		}
		trials += n
		if slices.Index(rank, s) > slices.Index(rank, worst) {
			worst = s
		}
	}
	return fmt.Sprintf("%s (%s)", worst, thousands(trials))
}

func thousands(n uint64) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// Doc is the published evidence: a function of the raw results and nothing
// else, so anybody can check it. Providers without results are listed too.
func Doc(all []Runs, providers []string, rawDir string) string {
	var b strings.Builder
	columns := slices.Clone(all)
	for _, p := range providers {
		if !slices.ContainsFunc(all, func(r Runs) bool { return r.Provider == p }) {
			columns = append(columns, Runs{Provider: p})
		}
	}
	b.WriteString("# What object stores really do\n\n")
	b.WriteString("Generated from the raw results in `" + rawDir + "/` by `make provider-evidence`. Do not edit by hand.\n")
	b.WriteString("The number behind a result is how many trials it stands on, over all runs. \"not tested\" means\nthat: nothing is claimed.\n\n")

	head := []string{"Capability"}
	for _, c := range columns {
		head = append(head, title(c))
	}
	rows := [][]string{head}
	for _, c := range capabilities {
		row := []string{fmt.Sprintf("%s (%s)", c.name, strings.Join(c.suites, ", "))}
		for _, r := range columns {
			row = append(row, cell(r, c.suites))
		}
		rows = append(rows, row)
	}
	table(&b, rows)

	b.WriteString("## Verdicts for authoritative mode\n\n")
	rows = [][]string{{"Provider", "Verdict", "Why"}}
	byProvider := map[string][]Runs{}
	for _, r := range columns {
		byProvider[r.Provider] = append(byProvider[r.Provider], r)
	}
	for _, p := range core.SortedKeys(byProvider) {
		v, why := store.NotTested, "no results"
		if len(byProvider[p][0].Sources) > 0 {
			v, why = Verdict(byProvider[p])
		}
		rows = append(rows, []string{title(Runs{Provider: p}), strings.ReplaceAll(string(v), "_", " "), why})
	}
	table(&b, rows)

	b.WriteString("## What else came out\n\n")
	rows = [][]string{{"Store", "Suite", "What", "Seen"}}
	for _, r := range all {
		for _, s := range Suites() {
			facts := map[string][]string{}
			for _, src := range r.Sources {
				res, _ := src.Result(s.ID)
				for what, f := range res.Facts {
					if !slices.Contains(facts[what], f) {
						facts[what] = append(facts[what], f)
					}
				}
			}
			for _, what := range core.SortedKeys(facts) {
				rows = append(rows, []string{title(r), s.ID, strings.ReplaceAll(what, "_", " "), strings.Join(facts[what], "; ")})
			}
		}
	}
	table(&b, rows)

	b.WriteString("## Late writes\n\nCreates held on the wire past their client's timeout, by what the client did as it gave up.\n\n")
	rows = [][]string{{"Store", "Client", "Never landed", "Landed late", "412 after the key was taken", "No answer seen"}}
	for _, r := range all {
		if ran, _ := r.Status("PL-08"); ran == Skipped {
			continue
		}
		for _, end := range []string{"hung_up", "left_open"} {
			n := func(what string) string { return thousands(r.count("PL-08", end+"_"+what)) }
			rows = append(rows, []string{title(r), strings.ReplaceAll(end, "_", " "), n("never_landed"), n("landed_late"), n("late_precondition_failed"), n("late_ambiguous")})
		}
	}
	table(&b, rows)

	b.WriteString("## The log under chaos\n\nThree agents behind a fault proxy, killed and restarted while writers and readers go on.\n\n")
	rows = [][]string{{"Run", "Minutes", "Faults", "Kills", "Acknowledged", "Lost or doubled", "Longest wait for a write", "Commits audited", "Verifier errors"}}
	for _, r := range all {
		for _, src := range r.Sources {
			res, ok := src.Result("PL-15")
			if !ok || res.Status == Skipped {
				continue
			}
			rows = append(rows, []string{src.Run, fmt.Sprintf("%.3g", src.Params.EndToEnd.Minutes()), thousands(res.Trials), thousands(res.Counts["kills"]), thousands(res.Counts["acknowledged"]),
				thousands(res.Violations - res.Counts["verifier_errors"]), (time.Duration(res.Counts["longest_stall_ms"]) * time.Millisecond).Round(100 * time.Millisecond).String(), thousands(res.Counts["verified_commits"]), thousands(res.Counts["verifier_errors"])})
		}
	}
	table(&b, rows)

	b.WriteString("## Latency\n\nMilliseconds as one client sees them, from where the lab ran. Small is 1 KiB, large 1 MiB.\n\n")
	rows = [][]string{{"Store", "Request", "Samples", "p50", "p90", "p99", "p99.9"}}
	for _, r := range all {
		pooled := map[string][]Dist{}
		for _, src := range r.Sources {
			res, _ := src.Result("PL-14")
			for what, d := range res.Latency {
				pooled[what] = append(pooled[what], d)
			}
		}
		for _, what := range core.SortedKeys(pooled) {
			d := pool(pooled[what])
			ms := func(q int) string { return fmt.Sprintf("%.2f", float64(d.At(q).Microseconds())/1000) }
			rows = append(rows, []string{title(r), strings.ReplaceAll(what, "_", " "), thousands(uint64(d.N)), ms(5000), ms(9000), ms(9900), ms(9990)})
		}
	}
	table(&b, rows)

	b.WriteString("## Runs\n\n")
	rows = [][]string{{"Run", "Store", "Trials, writers", "Projected A, B", "Used A, B", "Result", "Note"}}
	for _, r := range all {
		for _, src := range r.Sources {
			ab := func(u store.Usage) string {
				return thousands(u.ByClass(store.ClassA)) + ", " + thousands(u.ByClass(store.ClassB))
			}
			rows = append(rows, []string{fmt.Sprintf("[%s](%s)", src.Run, path.Join(path.Base(rawDir), path.Base(src.File))), title(r), fmt.Sprintf("%s, %d", thousands(uint64(src.Params.Trials)), src.Params.Writers),
				ab(src.Projected), ab(src.Used), string(src.Outcome()), src.Note})
		}
	}
	table(&b, rows)
	first := all[0].Sources[0]
	fmt.Fprintf(&b, "Suites %s, engine %s. A is PUT and LIST, B is GET and HEAD. Used counts everything a run sent,\ncleaning up and the verifier included. The chaos run is projected at most, the others exactly.\n", first.SuiteRevision, first.Engine)
	for _, r := range all {
		if diff := r.Disagreements(); len(diff) > 0 {
			fmt.Fprintf(&b, "\nRuns on %s disagree on %s.\n", title(r), strings.Join(diff, ", "))
		}
		if over := r.Overspent(); len(over) > 0 {
			fmt.Fprintf(&b, "\nMore was sent than projected: %s.\n", strings.Join(over, ", "))
		}
	}
	return b.String()
}

func (r Runs) count(suite, what string) uint64 {
	var n uint64
	for _, src := range r.Sources {
		res, _ := src.Result(suite)
		n += res.Counts[what]
	}
	return n
}
