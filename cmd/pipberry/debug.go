package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/dir"
)

func (c *cli) debugCmd() *cobra.Command {
	debug := &cobra.Command{
		Use:   "debug",
		Short: "Inspect chains, segments and checkpoints",
		Args:  noArgs,
		RunE:  func(*cobra.Command, []string) error { return usagef("Usage: pipberry debug chain <cg> [--from <gen>]") },
	}
	var from uint64
	var path, root string
	var allowSpend, allowUnsafe bool
	chainCmd := &cobra.Command{
		Use:   "chain <cg>",
		Short: "Print a group's commit records, checking every link",
		Long: `Print a commit group's records read straight from the bucket. The chain is
replayed from generation 1 with the same checks readers apply, so a broken
link or an impossible record is reported where it is. The bucket comes from
--config (or PIPBERRY_* overrides), or --dir reads a snapshot directory.`,
		Args: args(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, a []string) error {
			cg := a[0]
			if err := format.ValidateID(cg); err != nil {
				return usageError{err}
			}
			var s store.Store
			if root != "" {
				if path != "" {
					return usagef("--dir and --config are exclusive")
				}
				d, err := dir.New(root)
				if err != nil {
					return err
				}
				s = d
			} else {
				cfg, err := config.Load(path, c.environ)
				if err != nil {
					return usageError{err}
				}
				if cfg.Storage.Provider == "memory" {
					return usagef("an in-memory store lives inside its agent; use --dir or an s3 config")
				}
				if s, _, err = c.openStore(cmd.Context(), cfg.Storage, allowSpend, allowUnsafe); err != nil {
					return err
				}
			}
			return c.printChain(cmd, s, cg, max(from, 1))
		},
	}
	f := chainCmd.Flags()
	f.Uint64Var(&from, "from", 1, "first generation to print")
	f.StringVar(&path, "config", "", "pipberry.yaml naming the bucket")
	f.StringVar(&root, "dir", "", "read a snapshot directory instead of a bucket")
	f.BoolVar(&allowSpend, "allow-spend", false, "allow a non-local endpoint, which the provider may bill")
	f.BoolVar(&allowUnsafe, "allow-unsafe", false, "read a provider whose profile says unsupported")
	debug.AddCommand(chainCmd)
	return debug
}

// rulesFor reads the producer rules from the group's topic, which readers
// validate with; they never change after revision 1.
func (c *cli) rulesFor(cmd *cobra.Command, s store.Store, cg string) (producer.Config, error) {
	topic, _, err := format.ParseGroupID(cg)
	if err != nil {
		return producer.Config{}, usagef("%q is not a commit group: %v", cg, err)
	}
	key := format.TopicRevisionKey(topic, 1)
	r := s.Get(cmd.Context(), store.GetRequest{Key: key})
	switch r.Outcome {
	case store.OK:
	case store.NotFound:
		fmt.Fprintf(c.stderr, "pipberry: %s is missing, so producer sequences are checked with the default producer rules\n", key)
		return producer.Config{}, nil
	default:
		if r.Err != nil {
			return producer.Config{}, fmt.Errorf("reading %s: %s: %w", key, r.Outcome, r.Err)
		}
		return producer.Config{}, fmt.Errorf("reading %s: %s", key, r.Outcome)
	}
	rev, err := format.DecodeTopicRevision(r.Body)
	if err != nil {
		return producer.Config{}, fmt.Errorf("%s: %w", key, err)
	}
	return producer.Config{Window: int(rev.Producers.Window), ExpiryMs: rev.Producers.ExpiryMs}, nil
}

func (c *cli) printChain(cmd *cobra.Command, s store.Store, cg string, from uint64) error {
	rules, err := c.rulesFor(cmd, s, cg)
	if err != nil {
		return err
	}
	st := chain.New(rules)
	tw := c.table()
	if !c.json {
		fmt.Fprintln(tw, "GEN\tKIND\tEPOCH\tWRITER\tCREATED\tDETAIL")
	}
	for gen := uint64(1); ; gen++ {
		r := s.Get(cmd.Context(), store.GetRequest{Key: format.LogKey(cg, gen)})
		if r.Outcome == store.NotFound {
			if gen == 1 {
				return fmt.Errorf("no commit records for %s", cg)
			}
			if err := tw.Flush(); err != nil {
				return err
			}
			if !c.json {
				fmt.Fprintf(c.stdout, "head %d, epoch %d, owner %s%s\n", st.Head(), st.Epoch(), st.Owner(), map[bool]string{true: ", sealed"}[st.Sealed()])
			}
			return nil
		}
		if r.Outcome != store.OK {
			_ = tw.Flush()
			return fmt.Errorf("reading %s: %s: %w", format.LogKey(cg, gen), r.Outcome, r.Err)
		}
		rec, err := st.ApplyBytes(r.Body)
		if err != nil {
			_ = tw.Flush()
			return fmt.Errorf("%s generation %d: %w", cg, gen, err)
		}
		if gen < from {
			continue
		}
		if c.json {
			fmt.Fprintf(c.stdout, "%s\n", r.Body)
			continue
		}
		created := time.UnixMilli(rec.CreatedMs).UTC().Format(time.RFC3339)
		fmt.Fprintf(tw, "%d\t%s\t%d\t%s\t%s\t%s\n", rec.Gen, rec.Kind, rec.Epoch, rec.Writer.Agent, created, detail(rec))
	}
}

func detail(c *format.Commit) string {
	var parts []string
	switch c.Kind {
	case format.KindGenesis:
		for _, p := range c.Genesis.Partitions {
			parts = append(parts, fmt.Sprintf("%s/%d", p.Topic, p.Partition))
		}
		return "owner " + c.Genesis.Owner + ", partitions " + strings.Join(parts, " ")
	case format.KindAppend:
		for _, e := range c.Entries {
			parts = append(parts, fmt.Sprintf("%s/%d offsets %d..%d in %d blocks", e.Topic, e.Partition, e.Offsets.First, e.Offsets.Last, len(e.Blocks)))
		}
		return strings.Join(parts, ", ")
	case format.KindEpochChange:
		return fmt.Sprintf("%s by %s after epoch %d", c.Change.Reason, c.Change.Owner, c.Change.From)
	case format.KindSeal:
		if c.Seal.Successor == "" {
			return "sealed"
		}
		return "sealed for " + c.Seal.Successor
	case format.KindTrim:
		for _, t := range c.Trims {
			parts = append(parts, fmt.Sprintf("%s/%d log start %d", t.Topic, t.Partition, t.LogStart))
		}
		return strings.Join(parts, ", ")
	}
	return ""
}
