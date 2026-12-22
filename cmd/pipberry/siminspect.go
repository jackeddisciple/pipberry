package main

import (
	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/inspect"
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
