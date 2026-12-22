package main

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/spf13/cobra"

	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

func (c *cli) groupCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "group",
		Short: "Commit and show consumer offsets",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry group show|commit <group> <topic> ...")
		},
	}
	cmd.AddCommand(c.groupShowCmd(), c.groupCommitCmd())
	return cmd
}

// groupPosition is a group's offset next to where the log starts and ends.
// Offset is nil when the group never committed for the partition.
type groupPosition struct {
	Partition uint32                `json:"partition"`
	LogStart  uint64                `json:"log_start"`
	End       uint64                `json:"next_offset"`
	Lag       uint64                `json:"lag"`
	Offset    *pipberry.GroupOffset `json:"committed"`
}

func (c *cli) groupShowCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "show <group> <topic> [partition]",
		Short: "Where a consumer group is in each partition, and how far behind",
		Args:  args(cobra.RangeArgs(2, 3)),
		RunE: func(cmd *cobra.Command, a []string) error {
			ctx := cmd.Context()
			var parts []uint32
			if len(a) == 3 {
				p, err := partitionArg(a[2])
				if err != nil {
					return err
				}
				parts = append(parts, p)
			}
			cl, err := c.client(ctx)
			if err != nil {
				return err
			}
			if parts == nil {
				t, err := cl.DescribeTopic(ctx, a[1])
				if err != nil {
					return err
				}
				for p := range t.Partitions {
					parts = append(parts, p)
				}
			}
			out := make([]groupPosition, len(parts))
			for i, p := range parts {
				at, ok, err := cl.FetchOffset(ctx, a[0], a[1], p)
				if err != nil {
					return err
				}
				info, err := cl.DescribePartition(ctx, a[1], p)
				if err != nil {
					return err
				}
				pos := groupPosition{Partition: p, LogStart: info.LogStart, End: info.NextOffset}
				from := pos.LogStart
				if ok {
					pos.Offset, from = &at, max(at.Offset, from)
				}
				// The end was read after the offset, but maybe from an older head.
				pos.End = max(pos.End, from)
				pos.Lag = pos.End - from
				out[i] = pos
			}
			if c.json {
				return c.printJSON(map[string]any{"group": a[0], "topic": a[1], "partitions": out})
			}
			tw := c.table()
			fmt.Fprintln(tw, "PARTITION\tOFFSET\tEND\tLAG\tCOMMITS\tMEMBER\tMETADATA")
			for _, p := range out {
				if p.Offset == nil {
					fmt.Fprintf(tw, "%d\t-\t%d\t%d\t0\t-\t-\n", p.Partition, p.End, p.Lag)
					continue
				}
				fmt.Fprintf(tw, "%d\t%d\t%d\t%d\t%d\t%s\t%s\n", p.Partition, p.Offset.Offset, p.End, p.Lag, p.Offset.Generation, p.Offset.Member, dash(printable(p.Offset.Metadata)))
			}
			return tw.Flush()
		},
	}
}

// printable keeps what a member noted on one line of a table.
func printable(s string) string {
	if q := strconv.Quote(s); q != `"`+s+`"` {
		return q
	}
	return s
}

func (c *cli) groupCommitCmd() *cobra.Command {
	var member, metadata string
	var on uint64
	cmd := &cobra.Command{
		Use:   "commit <group> <topic> <partition> <offset|beginning|end>",
		Short: "Set a consumer group's offset for a partition",
		Long: `Set the offset a consumer group resumes at. Members that are running notice
at their next commit, which is refused, so stop them first.

--if-generation commits only if the group's newest commit is that one, as
"group show" counts them. Without it the commit goes on top of any other.`,
		Args: args(cobra.ExactArgs(4)),
		RunE: func(cmd *cobra.Command, a []string) error {
			ctx := cmd.Context()
			p, err := partitionArg(a[2])
			if err != nil {
				return err
			}
			oc := pipberry.OffsetCommit{Group: a[0], Topic: a[1], Partition: p, Member: member, Metadata: metadata}
			named := a[3] == "beginning" || a[3] == "end"
			if !named {
				if oc.Offset, err = strconv.ParseUint(a[3], 10, 64); err != nil {
					return usagef("the offset is a number, beginning or end, not %q", a[3])
				}
			}
			if cmd.Flags().Changed("if-generation") {
				oc.On = &on
			}
			cl, err := c.client(ctx)
			if err != nil {
				return err
			}
			if named {
				info, err := cl.DescribePartition(ctx, a[1], p)
				if err != nil {
					return err
				}
				if oc.Offset = info.LogStart; a[3] == "end" {
					oc.Offset = info.NextOffset
				}
			}
			at, err := cl.CommitOffset(ctx, oc)
			var conflict *pipberry.OffsetConflictError
			if errors.As(err, &conflict) {
				return fmt.Errorf("%w (commit %d)", err, conflict.Current.Generation)
			}
			if err != nil {
				return err
			}
			if c.json {
				return c.printJSON(at)
			}
			fmt.Fprintf(c.stdout, "%s is at offset %d of %s/%d (commit %d)\n", at.Group, at.Offset, at.Topic, at.Partition, at.Generation)
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&member, "member", "cli", "member ID to commit as")
	f.StringVar(&metadata, "metadata", "", "a note kept with the offset")
	f.Uint64Var(&on, "if-generation", 0, "commit only on top of this commit, 0 for none yet")
	return cmd
}
