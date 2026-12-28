package main

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/campaign"
)

func (c *cli) simReportCmd() *cobra.Command {
	var doc string
	var check bool
	cmd := &cobra.Command{
		Use:   "report <dir>",
		Short: "Turn the reports of campaigns into a page",
		Long: `Turn what sim campaign --report wrote into a page. The reports of a release are
in <dir>/<version>/, and have to be of one commit. The newest release comes
first, with what its seeds went through and how to run them again.`,
		RunE: func(_ *cobra.Command, args []string) error {
			if len(args) != 1 {
				return usagef("name the directory of the reports, such as docs/evidence/campaigns")
			}
			rs, err := campaign.ReadReleases(args[0])
			if err != nil {
				return err
			}
			if doc == "" {
				_, err := fmt.Fprint(c.stdout, campaign.Doc(rs))
				return err
			}
			return publish(doc, campaign.Doc(rs), nil, check, "make campaign-evidence")
		},
	}
	cmd.Flags().StringVar(&doc, "doc", "", "write the page to this `file` and not to stdout")
	cmd.Flags().BoolVar(&check, "check", false, "write nothing and fail if --doc is out of date")
	return cmd
}
