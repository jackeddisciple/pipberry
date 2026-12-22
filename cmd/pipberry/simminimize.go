package main

import (
	"fmt"
	"io"
	"runtime"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/minimize"
)

type runSize struct {
	Events    uint64 `json:"events"`
	Faults    int    `json:"faults"`
	Nodes     int    `json:"nodes"`
	VirtualMs int64  `json:"virtual_ms"`
}

func sizeOf(s minimize.Size) runSize {
	return runSize{Events: s.Events, Faults: s.Faults, Nodes: s.Nodes, VirtualMs: s.Virtual.Milliseconds()}
}

func (c *cli) simMinimizeCmd() *cobra.Command {
	var (
		out, note      string
		runs, parallel int
	)
	cmd := &cobra.Command{
		Use:   "minimize <bundle>",
		Short: "Shrink a failing run to a few events that still break the same invariant",
		Long: `Shrink the run a bundle holds, and write the small one as a bundle of its own
under --out. Faults are taken out, delays and outages shortened, the scenario's
agents, clients, partitions and records lowered, and the run cut right after its
violation, for as long as the same invariant still breaks and --runs lasts. The
result does not depend on --parallel. Exit status is 1 when this build runs the
bundle without the violation.`,
		Args: args(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, a []string) error {
			if runs < 1 || parallel < 1 {
				return usagef("--runs and --parallel must be at least 1")
			}
			b, err := bundle.Read(a[0])
			if err != nil {
				return err
			}
			start := time.Now()
			rep, err := minimize.Bundle(cmd.Context(), b, minimize.Options{Runs: runs, Parallel: parallel, Build: c.build()})
			if err != nil {
				return err
			}
			took := time.Since(start)
			if note != "" {
				rep.Bundle.Manifest.Note = note
			}
			dir, err := bundle.Save(out, rep.Bundle)
			if err != nil {
				return err
			}
			if c.json {
				return c.printJSON(struct {
					From      string            `json:"from"`
					Before    runSize           `json:"before"`
					After     runSize           `json:"after"`
					Reruns    int               `json:"reruns"`
					Exhausted bool              `json:"exhausted"`
					Seconds   float64           `json:"seconds"`
					Violation *bundle.Violation `json:"violation"`
					Bundle    string            `json:"bundle"`
				}{b.Manifest.ID, sizeOf(rep.Before), sizeOf(rep.After), rep.Runs, rep.Exhausted, took.Seconds(), rep.Bundle.Manifest.Violation, dir})
			}
			printMinimized(c.stdout, rep, runs, took)
			fmt.Fprintf(c.stdout, "bundle      %s\n", dir)
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&out, "out", defaultBundles, "write the small bundle under this directory")
	f.IntVar(&runs, "runs", minimize.DefaultRuns, "most reruns to spend")
	f.IntVar(&parallel, "parallel", runtime.GOMAXPROCS(0), "simulations run at once")
	f.StringVar(&note, "note", "", "a note for the small bundle's manifest, instead of the one it had")
	return cmd
}

func printMinimized(w io.Writer, r *minimize.Report, budget int, took time.Duration) {
	x, y := r.Before, r.After
	fmt.Fprintf(w, "%-11s %10s %10s\n", "", "before", "after")
	fmt.Fprintf(w, "%-11s %10d %10d\n%-11s %10d %10d\n%-11s %10d %10d\n", "events", x.Events, y.Events, "faults", x.Faults, y.Faults, "nodes", x.Nodes, y.Nodes)
	fmt.Fprintf(w, "%-11s %10v %10v\n", "virtual", x.Virtual.Round(time.Millisecond), y.Virtual.Round(time.Millisecond))
	spent := ""
	if r.Exhausted {
		spent = ", all it was given: more --runs may shrink it further"
	}
	fmt.Fprintf(w, "reruns      %d of %d in %v%s\n", r.Runs, budget, took.Round(time.Millisecond), spent)
	v := r.Bundle.Manifest.Violation
	fmt.Fprintf(w, "violation   %s at event %d: %s\n", v.Invariant, v.AtEvent, v.Detail)
}
