package main

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/inspect"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/trace"
)

func filterFlags(cmd *cobra.Command, f *inspect.Filter) {
	cmd.Flags().BoolVar(&f.All, "all", false, "show routine entries too: reads, messages and machine steps")
	cmd.Flags().StringSliceVar(&f.Lanes, "lane", nil, "show only these lanes, such as agent-a or store")
	cmd.Flags().DurationVar(&f.From, "from", 0, "start at this virtual time")
	cmd.Flags().DurationVar(&f.Until, "until", 0, "stop at this virtual time")
}

func checkFilter(f inspect.Filter) error {
	if f.From < 0 || f.Until < 0 || f.Until > 0 && f.Until < f.From {
		return usagef("--from and --until must not be negative or cross")
	}
	return nil
}

func (c *cli) simInspectCmd() *cobra.Command {
	var (
		f    inspect.Filter
		html bool
	)
	cmd := &cobra.Command{
		Use:   "inspect <bundle>",
		Short: "Show a bundle's run as a timeline",
		Long: `Show the run in a bundle as a timeline with a lane for each agent and client
and for the store: writes with their outcomes, commits, epoch changes, faults,
acknowledgements, reads, and the point where the run broke an invariant. Routine
lookups, messages and machine steps show with --all. --html writes a page that
stands alone instead: pipberry sim inspect --html <bundle> > bug.html`,
		Args: args(cobra.ExactArgs(1)),
		RunE: func(_ *cobra.Command, a []string) error {
			if err := checkFilter(f); err != nil {
				return err
			}
			b, err := bundle.Read(a[0])
			if err != nil {
				return err
			}
			t, err := inspect.OfBundle(b)
			if err != nil {
				return err
			}
			if html {
				all := f.All
				f.All = true
				return t.View(f).HTML(c.stdout, all)
			}
			return t.View(f).Text(c.stdout)
		},
	}
	filterFlags(cmd, &f)
	cmd.Flags().BoolVar(&html, "html", false, "write an HTML page to stdout")
	return cmd
}

func (c *cli) simDiffCmd() *cobra.Command {
	var f inspect.Filter
	cmd := &cobra.Command{
		Use:   "diff <bundle> [<bundle or trace>]",
		Short: "Align two runs and show where they part",
		Long: `Align the timelines of two runs and show what only one of them has. Each is a
bundle or a trace file, trace.jsonl or trace.jsonl.zst. With one bundle, its
recorded run is compared with a replay of it by this build, as before and after a
fix. Times and random IDs do not count as differences.`,
		Args: args(cobra.RangeArgs(1, 2)),
		RunE: func(_ *cobra.Command, a []string) error {
			if err := checkFilter(f); err != nil {
				return err
			}
			before, err := bundle.ReadTrace(a[0])
			if err != nil {
				return err
			}
			var after []byte
			name := "a replay by this build"
			if len(a) == 2 {
				name = a[1]
				after, err = bundle.ReadTrace(a[1])
			} else {
				after, err = replayTrace(a[0])
			}
			if err != nil {
				return err
			}
			var sides [2]*inspect.Timeline
			for i, raw := range [][]byte{before, after} {
				events, err := trace.Parse(raw)
				if err != nil {
					return fmt.Errorf("%s: %w", []string{a[0], name}[i], err)
				}
				sides[i] = inspect.OfTrace(events).View(f)
			}
			return inspect.DiffText(c.stdout, a[0], name, inspect.Diff(sides[0], sides[1]))
		},
	}
	filterFlags(cmd, &f)
	return cmd
}

func replayTrace(dir string) ([]byte, error) {
	b, err := bundle.Read(dir)
	if err != nil {
		return nil, usagef("diff needs a second run, or one bundle to replay: %v", err)
	}
	cfg, err := b.Config("")
	if err != nil {
		return nil, err
	}
	cfg.Keep = true
	w := sim.NewWorld(cfg)
	w.Run()
	return w.Trace().JSONL(), nil
}
