package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/inspect"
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
	var (
		f               inspect.Filter
		html, unplanted bool
	)
	cmd := &cobra.Command{
		Use:   "diff <bundle> [<bundle or trace>]",
		Short: "Align two runs and show where they part",
		Long: `Align the timelines of two runs and show what only one of them has. Each is a
bundle or a trace file, trace.jsonl or trace.jsonl.zst. With one bundle, its
recorded run is compared with a replay of it by this build, as before and after a
fix, or --without-plant with the same schedule without the planted bug. Times and
random IDs do not count as differences. --html writes a page with the two side by
side instead: pipberry sim diff --html <bundle> > diff.html`,
		Args: args(cobra.RangeArgs(1, 2)),
		RunE: func(_ *cobra.Command, a []string) error {
			if err := checkFilter(f); err != nil {
				return err
			}
			if unplanted && len(a) == 2 {
				return usagef("--without-plant replays one bundle")
			}
			x := inspect.Side{Name: a[0], Short: "a"}
			var err error
			if x.Timeline, err = timelineOf(a[0]); err != nil {
				return err
			}
			var y inspect.Side
			if len(a) == 2 {
				y.Name, y.Short = a[1], "b"
				y.Timeline, err = timelineOf(a[1])
			} else {
				y, x.Short, err = c.again(a[0], unplanted)
			}
			if err != nil {
				return err
			}
			all := f.All
			f.All = all || html
			x.Timeline, y.Timeline = x.View(f), y.View(f)
			if html {
				return inspect.DiffHTML(c.stdout, x, y, all)
			}
			return inspect.DiffText(c.stdout, x.Name, y.Name, inspect.Diff(x.Timeline, y.Timeline))
		},
	}
	filterFlags(cmd, &f)
	cmd.Flags().BoolVar(&html, "html", false, "write an HTML page to stdout")
	cmd.Flags().BoolVar(&unplanted, "without-plant", false, "replay the bundle without its planted bug")
	return cmd
}

// timelineOf reads a bundle, or a trace file by itself.
func timelineOf(path string) (*inspect.Timeline, error) {
	if info, err := os.Stat(path); err == nil && info.IsDir() {
		b, err := bundle.Read(path)
		if err != nil {
			return nil, err
		}
		return inspect.OfBundle(b)
	}
	raw, err := bundle.ReadTrace(path)
	if err != nil {
		return nil, err
	}
	events, err := trace.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return inspect.OfTrace(events), nil
}

// again replays a bundle, and says what to call the run it holds beside that.
func (c *cli) again(dir string, unplanted bool) (run inspect.Side, recorded string, err error) {
	b, err := bundle.Read(dir)
	if err != nil {
		return run, "", usagef("diff needs a second run, or one bundle to replay: %v", err)
	}
	run.Name, run.Short, recorded = "a replay by this build", "replayed", "recorded"
	if unplanted {
		if b.Manifest.Plant == "" {
			return run, "", usagef("no bug is planted in %s", dir)
		}
		run.Name, run.Short, recorded = "the same schedule without "+b.Manifest.Plant, "without it", "with the bug"
	}
	again, err := bundle.Rerun(b, unplanted, c.build())
	if err != nil {
		return run, "", err
	}
	run.Timeline, err = inspect.OfBundle(again)
	return run, recorded, err
}
