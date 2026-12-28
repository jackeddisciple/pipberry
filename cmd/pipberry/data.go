package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/server"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// client dials the agents named by --server (comma separated).
func (c *cli) client(ctx context.Context) (*pipberry.Client, error) {
	var urls []string
	for u := range strings.SplitSeq(c.server, ",") {
		if u = strings.TrimSpace(u); u != "" {
			urls = append(urls, u)
		}
	}
	if len(urls) == 0 {
		return nil, usagef("--server names no agent")
	}
	secure, err := server.ClientTLS(c.tls)
	if err != nil {
		return nil, err
	}
	dial := func() (*pipberry.Client, error) {
		return pipberry.Dial(ctx, urls[0], pipberry.WithToken(c.token), pipberry.WithTLS(secure), pipberry.WithEndpoints(urls[1:]...))
	}
	cl, err := dial()
	for until := time.Now().Add(early); errors.Is(err, syscall.ECONNREFUSED) && nearby(urls) && time.Now().Before(until) && ctx.Err() == nil; cl, err = dial() {
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		return nil, fmt.Errorf("%w\nstart an agent with pipberry dev, or point --server or PIPBERRY_SERVER at one", err)
	}
	return cl, nil
}

// early is how long an agent on this machine may take to come up: people start
// one and go on in the same breath.
const early = 3 * time.Second

func nearby(urls []string) bool {
	return !slices.ContainsFunc(urls, func(raw string) bool {
		u, err := url.Parse(raw)
		return err != nil || u.Hostname() != "localhost" && !net.ParseIP(u.Hostname()).IsLoopback()
	})
}

func (c *cli) table() *tabwriter.Writer { return tabwriter.NewWriter(c.stdout, 0, 4, 2, ' ', 0) }

// ---- flag values -----------------------------------------------------------

type sizeFlag struct{ v *config.Size }

func (f sizeFlag) String() string     { return f.v.String() }
func (f sizeFlag) Set(s string) error { return f.v.UnmarshalText([]byte(s)) }
func (sizeFlag) Type() string         { return "size" }

// retentionFlag is a duration that also takes days ("7d") and "forever".
type retentionFlag struct{ ms *int64 }

func (f retentionFlag) String() string { return formatRetention(*f.ms) }
func (f retentionFlag) Set(s string) error {
	ms, err := parseRetention(s)
	*f.ms = ms
	return err
}
func (retentionFlag) Type() string { return "duration" }

func parseRetention(s string) (int64, error) {
	if s == "forever" || s == "0" {
		return 0, nil
	}
	if days, ok := strings.CutSuffix(s, "d"); ok {
		n, err := strconv.ParseInt(days, 10, 64)
		if err != nil || n <= 0 || n > 1<<20 {
			return 0, fmt.Errorf("%q is not a number of days", s)
		}
		return n * 24 * 3600 * 1000, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < time.Millisecond {
		return 0, fmt.Errorf("%q is not a retention such as 7d, 12h or forever", s)
	}
	return d.Milliseconds(), nil
}

func formatRetention(ms int64) string {
	const day = 24 * 3600 * 1000
	switch {
	case ms == 0:
		return "forever"
	case ms%day == 0:
		return strconv.FormatInt(ms/day, 10) + "d"
	default:
		return (time.Duration(ms) * time.Millisecond).String()
	}
}

func formatBytes(n int64) string {
	if n == 0 {
		return "unlimited"
	}
	return config.Size(n).String()
}

// ---- topics ----------------------------------------------------------------

func (c *cli) topicCmd() *cobra.Command {
	topic := &cobra.Command{
		Use:   "topic",
		Short: "Create, describe, list and alter topics",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry topic create|describe|list|alter")
		},
	}
	var spec pipberry.TopicSpec
	var retentionBytes, maxRecord config.Size
	create := &cobra.Command{
		Use:   "create <name>",
		Short: "Create a topic; repeating the same create is harmless",
		Args:  args(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, a []string) error {
			cl, err := c.client(cmd.Context())
			if err != nil {
				return err
			}
			spec.RetentionBytes, spec.MaxRecordBytes = int64(retentionBytes), uint32(maxRecord)
			t, created, err := cl.CreateTopic(cmd.Context(), a[0], spec)
			if err != nil {
				return err
			}
			if c.json {
				return c.printJSON(map[string]any{"topic": t, "created": created})
			}
			if created {
				fmt.Fprintf(c.stdout, "created topic %s with %s\n", t.Name, count(int(t.Partitions), "partition"))
			} else {
				fmt.Fprintf(c.stdout, "topic %s already exists with this configuration\n", t.Name)
			}
			return nil
		},
	}
	f := create.Flags()
	f.Uint32Var(&spec.Partitions, "partitions", 1, "number of partitions")
	f.Uint32Var(&spec.CGSize, "cg-size", 0, "partitions that share a commit group, and --partitions is a multiple of it (default 1)")
	f.Var(retentionFlag{&spec.RetentionMs}, "retention", "how long records are kept: 7d, 12h or forever")
	f.Var(sizeFlag{&retentionBytes}, "retention-bytes", "bytes kept per partition, 0 for unlimited")
	f.Var(sizeFlag{&maxRecord}, "max-record-bytes", "largest record accepted (default 1MiB)")

	describe := &cobra.Command{
		Use:   "describe <name>",
		Short: "Show a topic's current revision",
		Args:  args(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, a []string) error {
			cl, err := c.client(cmd.Context())
			if err != nil {
				return err
			}
			t, err := cl.DescribeTopic(cmd.Context(), a[0])
			if err != nil {
				return err
			}
			if c.json {
				return c.printJSON(t)
			}
			tw := c.table()
			for _, row := range [][2]string{
				{"topic", t.Name}, {"id", t.ID}, {"revision", strconv.FormatUint(t.Revision, 10)},
				{"partitions", strconv.FormatUint(uint64(t.Partitions), 10)}, {"cg size", strconv.FormatUint(uint64(t.CGSize), 10)},
				{"retention", formatRetention(t.RetentionMs)}, {"retention bytes", formatBytes(t.RetentionBytes)},
				{"max record bytes", formatBytes(int64(t.MaxRecordBytes))}, {"created", t.Created.Format(time.RFC3339)},
			} {
				fmt.Fprintf(tw, "%s:\t%s\n", row[0], row[1])
			}
			return tw.Flush()
		},
	}

	list := &cobra.Command{
		Use:   "list",
		Short: "List topics",
		Args:  noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cl, err := c.client(cmd.Context())
			if err != nil {
				return err
			}
			ts, err := cl.ListTopics(cmd.Context())
			if err != nil {
				return err
			}
			if c.json {
				return c.printJSON(ts)
			}
			if len(ts) == 0 {
				fmt.Fprintln(c.stdout, "no topics")
				return nil
			}
			tw := c.table()
			fmt.Fprintln(tw, "NAME\tPARTITIONS\tREVISION\tRETENTION\tMAX RECORD")
			for _, t := range ts {
				fmt.Fprintf(tw, "%s\t%d\t%d\t%s\t%s\n", t.Name, t.Partitions, t.Revision, formatRetention(t.RetentionMs), formatBytes(int64(t.MaxRecordBytes)))
			}
			return tw.Flush()
		},
	}

	var ch struct {
		partitions     uint32
		retention      int64
		retentionBytes config.Size
		maxRecord      config.Size
		ifRevision     uint64
	}
	alter := &cobra.Command{
		Use:   "alter <name>",
		Short: "Grow partitions or change retention and record limits",
		Args:  args(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, a []string) error {
			var change pipberry.TopicChange
			set := cmd.Flags().Changed
			if set("partitions") {
				change.Partitions = &ch.partitions
			}
			if set("retention") {
				change.RetentionMs = &ch.retention
			}
			if set("retention-bytes") {
				rb := int64(ch.retentionBytes)
				change.RetentionBytes = &rb
			}
			if set("max-record-bytes") {
				mr := uint32(ch.maxRecord)
				change.MaxRecordBytes = &mr
			}
			if change == (pipberry.TopicChange{}) {
				return usagef("nothing to change: pass --partitions, --retention, --retention-bytes or --max-record-bytes")
			}
			change.IfRevision = ch.ifRevision
			cl, err := c.client(cmd.Context())
			if err != nil {
				return err
			}
			t, changed, err := cl.AlterTopic(cmd.Context(), a[0], change)
			if err != nil {
				return err
			}
			if c.json {
				return c.printJSON(map[string]any{"topic": t, "changed": changed})
			}
			if changed {
				fmt.Fprintf(c.stdout, "altered topic %s: revision %d, %s\n", t.Name, t.Revision, count(int(t.Partitions), "partition"))
			} else {
				fmt.Fprintf(c.stdout, "topic %s unchanged\n", t.Name)
			}
			return nil
		},
	}
	af := alter.Flags()
	af.Uint32Var(&ch.partitions, "partitions", 0, "new partition count; partitions only grow")
	af.Var(retentionFlag{&ch.retention}, "retention", "7d, 12h or forever")
	af.Var(sizeFlag{&ch.retentionBytes}, "retention-bytes", "bytes kept per partition, 0 for unlimited")
	af.Var(sizeFlag{&ch.maxRecord}, "max-record-bytes", "largest record accepted")
	af.Uint64Var(&ch.ifRevision, "if-revision", 0, "apply only on top of this revision, so a stale retry cannot undo a newer change")

	topic.AddCommand(create, describe, list, alter)
	return topic
}

// ---- produce ---------------------------------------------------------------

type jsonRecord struct {
	Key       *string           `json:"key"`
	Value     json.RawMessage   `json:"value"`
	Headers   map[string]string `json:"headers"`
	Partition *uint32           `json:"partition"`
}

type lineRecord struct {
	line      int
	rec       pipberry.Record
	partition *uint32
}

// readRecords parses every line before anything is sent, so a bad line
// leaves nothing half written.
func readRecords(r io.Reader) ([]lineRecord, error) {
	var out []lineRecord
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	for n := 1; sc.Scan(); n++ {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.DisallowUnknownFields()
		var jr jsonRecord
		if err := dec.Decode(&jr); err != nil {
			return nil, fmt.Errorf("line %d: %w", n, err)
		}
		if dec.More() {
			return nil, fmt.Errorf("line %d: one JSON object per line", n)
		}
		if len(jr.Value) == 0 || string(jr.Value) == "null" {
			return nil, fmt.Errorf("line %d: value is required", n)
		}
		lr := lineRecord{line: n, partition: jr.Partition}
		if jr.Key != nil {
			lr.rec.Key = []byte(*jr.Key)
		}
		var s string
		if json.Unmarshal(jr.Value, &s) == nil {
			lr.rec.Value = []byte(s)
		} else {
			var buf bytes.Buffer
			if err := json.Compact(&buf, jr.Value); err != nil {
				return nil, fmt.Errorf("line %d: %w", n, err)
			}
			lr.rec.Value = buf.Bytes()
		}
		keys := make([]string, 0, len(jr.Headers))
		for k := range jr.Headers {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			lr.rec.Headers = append(lr.rec.Headers, pipberry.Header{Key: k, Value: []byte(jr.Headers[k])})
		}
		out = append(out, lr)
	}
	return out, sc.Err()
}

type producedRange struct {
	Partition uint32 `json:"partition"`
	Records   int    `json:"records"`
	First     uint64 `json:"first"`
	Last      uint64 `json:"last"`
}

func (c *cli) produceCmd() *cobra.Command {
	var file string
	var partition uint32
	cmd := &cobra.Command{
		Use:   "produce <topic> --file events.jsonl",
		Short: "Produce records from JSON lines: {\"key\": ..., \"value\": ..., \"headers\": {...}}",
		Long: `Produce records from JSON lines, one object per line:

  {"key": "order-42", "value": {"qty": 1}, "headers": {"source": "web"}, "partition": 0}

A string value is sent as is, any other JSON value as compact JSON. Keyed
records go to the partition chosen by the key (FNV-1a), unkeyed ones round
robin, unless the line or --partition names one. Every line is checked
before anything is sent.`,
		Args: args(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, a []string) error {
			in := io.Reader(os.Stdin)
			if file != "-" {
				f, err := os.Open(file)
				if err != nil {
					return err
				}
				defer f.Close()
				in = f
			}
			recs, err := readRecords(in)
			if err != nil {
				return fmt.Errorf("%s: %w", file, err)
			}
			if len(recs) == 0 {
				return fmt.Errorf("%s holds no records", file)
			}
			ctx := cmd.Context()
			cl, err := c.client(ctx)
			if err != nil {
				return err
			}
			topic, err := cl.DescribeTopic(ctx, a[0])
			if err != nil {
				return err
			}
			fixed := cmd.Flags().Changed("partition")
			if fixed && partition >= topic.Partitions {
				return fmt.Errorf("--partition %d: %s has %s", partition, a[0], count(int(topic.Partitions), "partition"))
			}
			for _, r := range recs {
				if !fixed && r.partition != nil && *r.partition >= topic.Partitions {
					return fmt.Errorf("line %d: partition %d, %s has %s", r.line, *r.partition, a[0], count(int(topic.Partitions), "partition"))
				}
			}
			// Close flushes, so batches wait for it rather than a timer.
			p := cl.Producer(a[0], pipberry.ProducerOptions{MaxBatchDelay: time.Minute})
			results := make([]*pipberry.Result, len(recs))
			for i, r := range recs {
				switch {
				case fixed:
					results[i] = p.SendTo(ctx, partition, r.rec)
				case r.partition != nil:
					results[i] = p.SendTo(ctx, *r.partition, r.rec)
				default:
					results[i] = p.Send(ctx, r.rec)
				}
			}
			closeErr := p.Close(ctx)
			ranges := map[uint32]*producedRange{}
			var failed []string
			for i, res := range results {
				off, err := res.Wait(ctx)
				if err != nil {
					failed = append(failed, fmt.Sprintf("line %d: %v", recs[i].line, err))
					continue
				}
				pr := ranges[res.Partition()]
				if pr == nil {
					pr = &producedRange{Partition: res.Partition(), First: off, Last: off}
					ranges[res.Partition()] = pr
				}
				pr.Records++
				pr.First, pr.Last = min(pr.First, off), max(pr.Last, off)
			}
			var parts []producedRange
			for _, pr := range ranges {
				parts = append(parts, *pr)
			}
			slices.SortFunc(parts, func(x, y producedRange) int { return int(x.Partition) - int(y.Partition) })
			ok := len(recs) - len(failed)
			if c.json {
				if err := c.printJSON(map[string]any{"topic": a[0], "records": ok, "failed": len(failed), "partitions": parts}); err != nil {
					return err
				}
			} else {
				fmt.Fprintf(c.stdout, "produced %s to %s\n", count(ok, "record"), a[0])
				for _, pr := range parts {
					at := fmt.Sprintf("offsets %d..%d", pr.First, pr.Last)
					if pr.First == pr.Last {
						at = fmt.Sprintf("offset %d", pr.First)
					}
					fmt.Fprintf(c.stdout, "  partition %d: %s at %s\n", pr.Partition, count(pr.Records, "record"), at)
				}
			}
			if len(failed) > 0 {
				return exitError{code: 1, msg: "pipberry produce: " + strings.Join(failed, "\n")}
			}
			if closeErr != nil && !errors.Is(closeErr, context.Canceled) {
				return closeErr
			}
			return nil
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "-", "JSON lines file, - for stdin")
	cmd.Flags().Uint32Var(&partition, "partition", 0, "send every record to this partition")
	return cmd
}

// ---- consume ---------------------------------------------------------------

const (
	commitEvery   = 5 * time.Second
	commitTimeout = 10 * time.Second
)

type consumedRecord struct {
	Offset    uint64            `json:"offset"`
	Timestamp time.Time         `json:"timestamp"`
	Key       *string           `json:"key,omitempty"`
	KeyB64    []byte            `json:"key_base64,omitempty"`
	Value     *string           `json:"value,omitempty"`
	ValueB64  []byte            `json:"value_base64,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
}

func text(b []byte) (*string, []byte) {
	if b == nil {
		return nil, nil
	}
	if utf8.Valid(b) {
		s := string(b)
		return &s, nil
	}
	return nil, b
}

func (c *cli) consumeCmd() *cobra.Command {
	var partition uint32
	var from string
	var fresh, follow bool
	var maxRecords int
	var group, member string
	cmd := &cobra.Command{
		Use:   "consume <topic> --partition 0 --from beginning",
		Short: "Read records from one partition, in cached or fresh mode",
		Long: `Read one partition in offset order. Text output is one record per line:
offset, key and value separated by tabs. With --json each line is a JSON
object. Reading stops at the end unless --follow is given.

With --group reading resumes at the group's offset, and what was printed is
committed every few seconds and at the end. --from is for a group that has no
offset yet.`,
		Args: args(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, a []string) error {
			if maxRecords < 0 {
				return usagef("--max cannot be negative")
			}
			opts := []pipberry.ConsumerOption{}
			switch from {
			case "beginning":
				opts = append(opts, pipberry.FromBeginning())
			case "end":
				opts = append(opts, pipberry.FromEnd())
			default:
				off, err := strconv.ParseUint(from, 10, 64)
				if err != nil {
					return usagef("--from takes beginning, end or an offset, not %q", from)
				}
				opts = append(opts, pipberry.FromOffset(off))
			}
			if fresh {
				opts = append(opts, pipberry.Fresh())
			}
			if group != "" {
				opts = append(opts, pipberry.Group(group, member))
			}
			if !follow {
				opts = append(opts, pipberry.StopAtEnd())
			}
			ctx := cmd.Context()
			cl, err := c.client(ctx)
			if err != nil {
				return err
			}
			cons := cl.Consumer(a[0], partition, opts...)
			enc := json.NewEncoder(c.stdout)
			committed := time.Now()
			for n := 0; (maxRecords == 0 || n < maxRecords) && cons.Next(ctx); n++ {
				if err := c.printRecord(enc, cons.Record()); err != nil {
					return err
				}
				if group != "" && time.Since(committed) > commitEvery {
					if err := cons.Commit(ctx); err != nil && ctx.Err() == nil {
						return err
					}
					committed = time.Now()
				}
			}
			if group != "" {
				// An interrupt ends the reading, not the commit of what was read.
				last, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
				defer cancel()
				if err := cons.Commit(last); err != nil {
					return err
				}
			}
			// Interrupting --follow is how it ends, not a failure.
			if err := cons.Err(); err != nil && (!follow || ctx.Err() == nil) {
				return err
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.Uint32VarP(&partition, "partition", "p", 0, "partition to read")
	f.StringVar(&from, "from", "beginning", "beginning, end or an offset")
	f.BoolVar(&fresh, "fresh", false, "read the newest head on every fetch")
	f.BoolVar(&follow, "follow", false, "keep waiting for new records")
	f.IntVar(&maxRecords, "max", 0, "stop after this many records")
	f.StringVar(&group, "group", "", "consumer group to resume and commit for")
	f.StringVar(&member, "member", "cli", "member ID to commit as")
	return cmd
}

func (c *cli) printRecord(enc *json.Encoder, r pipberry.Record) error {
	if !c.json {
		_, err := fmt.Fprintf(c.stdout, "%d\t%s\t%s\n", r.Offset, r.Key, r.Value)
		return err
	}
	out := consumedRecord{Offset: r.Offset, Timestamp: r.Timestamp}
	out.Key, out.KeyB64 = text(r.Key)
	out.Value, out.ValueB64 = text(r.Value)
	for _, h := range r.Headers {
		if out.Headers == nil {
			out.Headers = map[string]string{}
		}
		out.Headers[h.Key] = string(h.Value)
	}
	return enc.Encode(out)
}

// ---- partitions and status -------------------------------------------------

func (c *cli) partitionCmd() *cobra.Command {
	part := &cobra.Command{
		Use:   "partition",
		Short: "Inspect partitions and move their ownership",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry partition describe|takeover|handoff <topic> <partition>")
		},
	}
	part.AddCommand(&cobra.Command{
		Use:   "describe <topic> <partition>",
		Short: "Owner, epoch, head generation, next offset and log start of a partition",
		Args:  args(cobra.ExactArgs(2)),
		RunE: func(cmd *cobra.Command, a []string) error {
			p, err := partitionArg(a[1])
			if err != nil {
				return err
			}
			cl, err := c.client(cmd.Context())
			if err != nil {
				return err
			}
			info, err := cl.DescribePartition(cmd.Context(), a[0], p)
			if err != nil {
				return err
			}
			if c.json {
				return c.printJSON(info)
			}
			tw := c.table()
			for _, row := range [][2]string{
				{"topic", info.Topic}, {"partition", strconv.FormatUint(uint64(info.Partition), 10)}, {"commit group", info.CommitGroup},
				{"state", info.State}, {"owner", info.Owner}, {"epoch", strconv.FormatUint(info.Epoch, 10)},
				{"head generation", strconv.FormatUint(info.Head, 10)}, {"next offset", strconv.FormatUint(info.NextOffset, 10)},
				{"log start", strconv.FormatUint(info.LogStart, 10)}, {"sealed", strconv.FormatBool(info.Sealed)},
				{"checkpoint", generation(info.Checkpoint)},
			} {
				fmt.Fprintf(tw, "%s:\t%s\n", row[0], row[1])
			}
			if info.Successor != "" {
				fmt.Fprintf(tw, "successor:\t%s\n", info.Successor)
			}
			if info.Reason != "" {
				fmt.Fprintf(tw, "reason:\t%s\n", info.Reason)
			}
			return tw.Flush()
		},
	})
	part.AddCommand(c.takeoverCmd(), c.handoffCmd())
	return part
}

func generation(g uint64) string {
	if g == 0 {
		return "none"
	}
	return strconv.FormatUint(g, 10)
}

func partitionArg(s string) (uint32, error) {
	p, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return 0, usagef("partition %q is not a number", s)
	}
	return uint32(p), nil
}

func (c *cli) takeoverCmd() *cobra.Command {
	var agent string
	cmd := &cobra.Command{
		Use:   "takeover <topic> <partition>",
		Short: "Make an agent claim the partition's commit group with an epoch change",
		Long: `Make an agent claim the partition's commit group with an epoch change.
The old owner stops at its next commit, idle probe or read of the newer
epoch. --agent picks one of the --url endpoints by agent ID; the default is
the first.`,
		Args: args(cobra.ExactArgs(2)),
		RunE: func(cmd *cobra.Command, a []string) error {
			p, err := partitionArg(a[1])
			if err != nil {
				return err
			}
			cl, err := c.client(cmd.Context())
			if err != nil {
				return err
			}
			own, err := cl.TakeOverPartition(cmd.Context(), agent, a[0], p)
			if err != nil {
				return err
			}
			if c.json {
				return c.printJSON(own)
			}
			fmt.Fprintf(c.stdout, "%s owns %s/%d (%s) at epoch %d\n", own.Owner, a[0], p, own.CommitGroup, own.Epoch)
			return nil
		},
	}
	cmd.Flags().StringVar(&agent, "agent", "", "agent ID of the endpoint that takes over")
	return cmd
}

func (c *cli) handoffCmd() *cobra.Command {
	var to string
	var force bool
	cmd := &cobra.Command{
		Use:   "handoff <topic> <partition> --to <agent>",
		Short: "Make the owner drain and seal the partition's commit group for a successor",
		Long: `Make the owner commit what it accepted, then seal the partition's commit
group for a successor, which takes over on its next request. The request
follows NOT_OWNER answers to the owner among the --url endpoints. Within
the minimum ownership dwell it is refused unless --force is given.`,
		Args: args(cobra.ExactArgs(2)),
		RunE: func(cmd *cobra.Command, a []string) error {
			p, err := partitionArg(a[1])
			if err != nil {
				return err
			}
			if to == "" {
				return usagef("--to names the successor")
			}
			cl, err := c.client(cmd.Context())
			if err != nil {
				return err
			}
			own, err := cl.HandOffPartition(cmd.Context(), a[0], p, to, force)
			if err != nil {
				return err
			}
			if c.json {
				return c.printJSON(own)
			}
			fmt.Fprintf(c.stdout, "sealed %s/%d (%s) at epoch %d for %s\n", a[0], p, own.CommitGroup, own.Epoch, own.Owner)
			return nil
		},
	}
	cmd.Flags().StringVar(&to, "to", "", "agent ID of the successor")
	cmd.Flags().BoolVar(&force, "force", false, "hand off inside the minimum ownership dwell")
	return cmd
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func (c *cli) statusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Agents, and the owner, epoch, head and offsets of every partition",
		Args:  noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			cl, err := c.client(ctx)
			if err != nil {
				return err
			}
			agents, agentErr := cl.Agents(ctx)
			ts, err := cl.ListTopics(ctx)
			if err != nil {
				return err
			}
			var parts []pipberry.PartitionInfo
			for _, t := range ts {
				for p := range t.Partitions {
					info, err := cl.DescribePartition(ctx, t.Name, p)
					if err != nil {
						info = pipberry.PartitionInfo{Topic: t.Name, Partition: p, State: "unavailable", Reason: err.Error()}
					}
					parts = append(parts, info)
				}
			}
			if c.json {
				return c.printJSON(map[string]any{"agents": agents, "partitions": parts})
			}
			tw := c.table()
			fmt.Fprintln(tw, "AGENT\tSTATE\tGROUPS\tCLUSTER\tVERSION\tMODE\tURL")
			for _, ag := range agents {
				fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\t%s\t%s\n", dash(ag.ID), ag.State, len(ag.Groups), dash(ag.Cluster), dash(ag.Version), dash(ag.Mode), ag.URL)
			}
			fmt.Fprintln(tw)
			if len(parts) == 0 {
				fmt.Fprintln(tw, "no topics")
				return tw.Flush()
			}
			fmt.Fprintln(tw, "TOPIC\tPARTITION\tSTATE\tOWNER\tEPOCH\tHEAD\tNEXT OFFSET\tLOG START")
			for _, p := range parts {
				fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%d\t%d\t%d\t%d\n", p.Topic, p.Partition, p.State, p.Owner, p.Epoch, p.Head, p.NextOffset, p.LogStart)
			}
			if err := tw.Flush(); err != nil {
				return err
			}
			if agentErr != nil {
				fmt.Fprintf(c.stderr, "warning: %v\n", agentErr)
			}
			return nil
		},
	}
}
