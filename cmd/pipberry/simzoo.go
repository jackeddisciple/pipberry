package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/zoo"
)

type zooRow struct {
	Bug       string  `json:"bug"`
	Zoo       string  `json:"zoo,omitempty"`
	Invariant string  `json:"invariant"`
	Scenario  string  `json:"scenario"`
	Caught    bool    `json:"caught"`
	Median    int     `json:"median_seeds"`
	Worst     int     `json:"worst_seeds"`
	Found     int     `json:"found"`
	Missed    int     `json:"missed"`
	Seeds     int     `json:"seeds"`
	Failed    int     `json:"failed"`
	First     uint64  `json:"first_seed"`
	Before    runSize `json:"before"`
	After     runSize `json:"after"`
	Bundle    string  `json:"bundle,omitempty"`
}

func (c *cli) simZooCmd() *cobra.Command {
	var (
		names                   []string
		trials, limit, parallel int
		from                    uint64
		out, doc                string
	)
	cmd := &cobra.Command{
		Use:   "zoo [--bugs zoo|all|<id>,...]",
		Short: "Measure how many seeds each planted bug takes to find, and how small it gets",
		Long: `Turn on each planted bug in the scenario meant to provoke it and run seeds in
order until it was caught --trials times by the invariant it breaks. Report the
median number of seeds that takes, and minimize the first failure into --out.
--doc writes the result as Markdown. Most of the bugs need a build tagged
planted. Exit status is 1 when a bug takes more than --limit seeds by the
median.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			bugs, err := zoo.Pick(names)
			if err != nil {
				return usagef("--bugs: %v", err)
			}
			o := zoo.Options{Bugs: bugs, Trials: trials, Limit: limit, From: from, Parallel: parallel, Out: out, Build: c.build()}
			if err := o.Validate(); err != nil {
				return usagef("%v", err)
			}
			var progress func(zoo.Result)
			if !c.json {
				progress = func(r zoo.Result) { printZooResult(c.stdout, r) }
			}
			rep, err := zoo.Run(cmd.Context(), o, progress)
			if err != nil {
				return err
			}
			if doc != "" {
				if err := writeDoc(doc, rep); err != nil {
					return err
				}
			}
			if c.json {
				if err := c.printJSON(zooRows(rep)); err != nil {
					return err
				}
			}
			if !rep.OK() {
				return exitError{code: 1, msg: fmt.Sprintf("pipberry sim: not every bug was caught within a median of %d seeds", limit)}
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringSliceVar(&names, "bugs", []string{"zoo"}, "bugs by zoo ID or name, or zoo for the twelve, or all")
	f.IntVar(&trials, "trials", 25, "how many times to find each bug")
	f.IntVar(&limit, "limit", zoo.DefaultLimit, "seeds after which a trial is given up, and the most the median may be")
	f.Uint64Var(&from, "from", 1, "first seed")
	f.IntVar(&parallel, "parallel", runtime.GOMAXPROCS(0), "simulations run at once")
	f.StringVar(&out, "out", filepath.Join("sim-out", "zoo"), "write the minimized bundles under this directory, or none if empty")
	f.StringVar(&doc, "doc", "", "write the result as Markdown to this file")
	return cmd
}

func writeDoc(path string, rep *zoo.Report) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	rep.WriteDoc(f)
	return f.Close()
}

func printZooResult(w io.Writer, r zoo.Result) {
	id := r.Bug.Zoo
	if id == "" {
		id = "     "
	}
	verdict := fmt.Sprintf("median %d seeds, worst %d, %d events to %d", r.Median, r.Worst, r.Before.Events, r.After.Events)
	if !r.OK {
		verdict = fmt.Sprintf("NOT CAUGHT: %d of %d trials missed", r.Missed, r.Missed+r.Found)
	}
	fmt.Fprintf(w, "%s %-26s %s %s  %s\n", id, r.Bug.Name, r.Bug.Invariant, r.Bug.Scenario, verdict)
}

func zooRows(rep *zoo.Report) []zooRow {
	rows := make([]zooRow, 0, len(rep.Results))
	for _, r := range rep.Results {
		rows = append(rows, zooRow{
			Bug: r.Bug.Name, Zoo: r.Bug.Zoo, Invariant: r.Bug.Invariant, Scenario: r.Bug.Scenario, Caught: r.OK,
			Median: r.Median, Worst: r.Worst, Found: r.Found, Missed: r.Missed, Seeds: r.Seeds, Failed: r.Failed, First: r.First,
			Before: sizeOf(r.Before), After: sizeOf(r.After), Bundle: r.Bundle,
		})
	}
	return rows
}
