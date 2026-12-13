package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/dir"
)

// bucketFlags name the bucket a debug command reads.
type bucketFlags struct {
	path, root              string
	allowSpend, allowUnsafe bool
}

func (b *bucketFlags) add(cmd *cobra.Command) {
	f := cmd.Flags()
	f.StringVar(&b.path, "config", "", "pipberry.yaml naming the bucket")
	f.StringVar(&b.root, "dir", "", "read a snapshot directory instead of a bucket")
	f.BoolVar(&b.allowSpend, "allow-spend", false, "allow a non-local endpoint, which the provider may bill")
	f.BoolVar(&b.allowUnsafe, "allow-unsafe", false, "read a provider whose profile says unsupported")
}

// openBucket returns the bucket, and the cluster that owns it when the
// config names one; a snapshot directory names it only in cluster.json.
func (c *cli) openBucket(cmd *cobra.Command, b bucketFlags) (store.Store, string, error) {
	if b.root == "" {
		cfg, err := config.Load(b.path, c.environ)
		if err != nil {
			return nil, "", usageError{err}
		}
		if cfg.Storage.Provider == "memory" {
			return nil, "", usagef("an in-memory store lives inside its agent; use --dir or an s3 config")
		}
		s, _, err := c.openStore(cmd.Context(), cfg.Storage, b.allowSpend, b.allowUnsafe)
		return s, cfg.Cluster, err
	}
	if b.path != "" {
		return nil, "", usagef("--dir and --config are exclusive")
	}
	d, err := dir.New(b.root)
	return d, "", err
}

// clusterOf reads the cluster ID from the bucket's cluster record.
func clusterOf(cmd *cobra.Command, s store.Store) (string, error) {
	r := s.Get(cmd.Context(), store.GetRequest{Key: format.ClusterKey()})
	if r.Outcome != store.OK {
		return "", fmt.Errorf("reading %s: %s", format.ClusterKey(), r.Outcome)
	}
	info, err := format.DecodeClusterInfo(r.Body)
	if err != nil {
		return "", fmt.Errorf("%s: %w", format.ClusterKey(), err)
	}
	return info.Cluster, nil
}

func (c *cli) debugCmd() *cobra.Command {
	debug := &cobra.Command{
		Use:   "debug",
		Short: "Inspect chains, segments and checkpoints",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry debug chain <cg> [--from <gen>] | debug recover <cg>")
		},
	}
	var from uint64
	var chainBucket bucketFlags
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
			s, _, err := c.openBucket(cmd, chainBucket)
			if err != nil {
				return err
			}
			return c.printChain(cmd, s, cg, max(from, 1))
		},
	}
	chainCmd.Flags().Uint64Var(&from, "from", 1, "first generation to print")
	chainBucket.add(chainCmd)

	var parallel int
	var timeout time.Duration
	var genesis bool
	var recoverBucket bucketFlags
	recoverCmd := &cobra.Command{
		Use:   "recover <cg>",
		Short: "Run a group's recovery and report what it rebuilt and what it cost",
		Long: `Run the recovery an agent runs before it serves a group: read the hint,
start from the newest checkpoint that matches its record, find the head,
fetch the records after it in parallel and replay them with the chain's
checks. Prints the recovered head, epoch, owner and partitions, the hint and
checkpoint used, and the store requests it took. A record that breaks the
chain halts recovery and is reported. --from-genesis ignores checkpoints, to
compare. Recovery retries a failing store for as long as it takes, so
--timeout bounds the wait. Nothing is written.`,
		Args: args(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, a []string) error {
			cg := a[0]
			if err := format.ValidateID(cg); err != nil {
				return usageError{err}
			}
			s, cluster, err := c.openBucket(cmd, recoverBucket)
			if err == nil && cluster == "" {
				cluster, err = clusterOf(cmd, s)
			}
			if err != nil {
				return err
			}
			return c.recoverGroup(cmd, s, recovery.Config{Cluster: cluster, CG: cg, Parallel: parallel, NoCheckpoints: genesis}, timeout)
		},
	}
	recoverCmd.Flags().IntVar(&parallel, "parallel", recovery.DefaultParallel, "record GETs in flight at once")
	recoverCmd.Flags().DurationVar(&timeout, "timeout", time.Minute, "give up if recovery has not finished by then")
	recoverCmd.Flags().BoolVar(&genesis, "from-genesis", false, "replay every record, ignoring checkpoints")
	recoverBucket.add(recoverCmd)
	debug.AddCommand(chainCmd, recoverCmd)
	return debug
}

type recoveredPartition struct {
	Topic     string `json:"topic"`
	Partition uint32 `json:"partition"`
	Next      uint64 `json:"next"`
	LogStart  uint64 `json:"log_start"`
}

type recoveryReport struct {
	CG         string               `json:"cg"`
	Code       string               `json:"code"`
	Reason     string               `json:"reason,omitempty"`
	Head       uint64               `json:"head"`
	Epoch      uint64               `json:"epoch"`
	Owner      string               `json:"owner"`
	Sealed     bool                 `json:"sealed"`
	Partitions []recoveredPartition `json:"partitions"`
	Hint       string               `json:"hint"`
	HintHead   uint64               `json:"hint_head,omitempty"`
	Checkpoint string               `json:"checkpoint,omitempty"`
	Rejected   int                  `json:"rejected_checkpoints,omitempty"`
	Lists      int                  `json:"lists"`
	Gets       int                  `json:"gets"`
	Probes     int                  `json:"probes"`
	Applied    int                  `json:"applied"`
}

// recoverGroup runs the recovery machine on the runtime, as an agent does,
// and prints its result. A halt prints what was rebuilt before it.
func (c *cli) recoverGroup(cmd *cobra.Command, s store.Store, cfg recovery.Config, timeout time.Duration) error {
	if timeout <= 0 {
		return usagef("--timeout must be positive")
	}
	cg := cfg.CG
	rules, err := c.rulesFor(cmd, s, cg)
	if err != nil {
		return err
	}
	cfg.Producers = rules
	m, err := recovery.New(cfg)
	if err != nil {
		return usageError{err}
	}
	rt := runtime.New(runtime.Config{Store: s})
	defer rt.Close()
	a, err := rt.Spawn("recovery/"+cg, m)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
	defer cancel()
	out, err := a.Call(ctx, recovery.Recover{})
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("recovery of %s did not finish within %v: the store kept failing or the chain is long; retry with a longer --timeout", cg, timeout)
	}
	if err != nil {
		return err
	}
	res := out.(recovery.Result)
	if res.Code == core.OK && res.State.Head() == 0 {
		return fmt.Errorf("no commit records for %s", cg)
	}
	rep := recoveryReport{
		CG: cg, Code: res.Code.String(), Reason: res.Reason,
		Head: res.State.Head(), Epoch: res.State.Epoch(), Owner: res.State.Owner(), Sealed: res.State.Sealed(),
		Partitions: []recoveredPartition{},
		Hint:       res.Report.Hint.String(), HintHead: res.Report.HintHead, Checkpoint: res.Report.Checkpoint, Rejected: res.Report.Rejected,
		Lists: res.Report.Lists, Gets: res.Report.Gets, Probes: res.Report.Probes, Applied: res.Report.Applied,
	}
	for _, ref := range res.State.Partitions() {
		p, _ := res.State.Partition(ref)
		rep.Partitions = append(rep.Partitions, recoveredPartition{Topic: ref.Topic, Partition: ref.Partition, Next: p.Next, LogStart: p.LogStart})
	}
	if err := c.printRecovery(rep); err != nil {
		return err
	}
	if res.Code != core.OK {
		return fmt.Errorf("recovery of %s halted: %s", cg, res.Reason)
	}
	return nil
}

func (c *cli) printRecovery(r recoveryReport) error {
	if c.json {
		b, err := json.Marshal(r)
		if err != nil {
			return err
		}
		fmt.Fprintf(c.stdout, "%s\n", b)
		return nil
	}
	tw := c.table()
	fmt.Fprintf(tw, "group\t%s\n", r.CG)
	fmt.Fprintf(tw, "head\t%d\n", r.Head)
	fmt.Fprintf(tw, "epoch\t%d\n", r.Epoch)
	fmt.Fprintf(tw, "owner\t%s\n", r.Owner)
	fmt.Fprintf(tw, "sealed\t%t\n", r.Sealed)
	for _, p := range r.Partitions {
		fmt.Fprintf(tw, "partition\t%s/%d next %d, log start %d\n", p.Topic, p.Partition, p.Next, p.LogStart)
	}
	hint := r.Hint
	if r.Hint == recovery.HintUsed.String() {
		hint += fmt.Sprintf(", head at least %d", r.HintHead)
	}
	fmt.Fprintf(tw, "hint\t%s\n", hint)
	ckpt := cmp.Or(r.Checkpoint, "none")
	if r.Rejected > 0 {
		ckpt += fmt.Sprintf(", %d rejected", r.Rejected)
	}
	fmt.Fprintf(tw, "checkpoint\t%s\n", ckpt)
	fmt.Fprintf(tw, "requests\t%d lists, %d gets, %d probes\n", r.Lists, r.Gets, r.Probes)
	fmt.Fprintf(tw, "applied\t%d records\n", r.Applied)
	return tw.Flush()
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
