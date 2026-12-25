package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/collect"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/dir"
)

// gcLine is one line of gc run --json: a segment or an upload that is not
// live, a log with something to prune, and at the end the report.
type gcLine struct {
	Segment string `json:"segment,omitempty"`
	Upload  string `json:"upload,omitempty"`
	Log     string `json:"log,omitempty"`
	ID      string `json:"id,omitempty"`
	Bytes   int64  `json:"bytes,omitempty"`
	// Records and Checkpoints of a log go, all of them older than Below.
	Records     uint64 `json:"records,omitempty"`
	Checkpoints uint64 `json:"checkpoints,omitempty"`
	Below       uint64 `json:"below,omitempty"`
	Why         string `json:"why,omitempty"`
	Detail      string `json:"detail,omitempty"`
	// Failed: a delete was not confirmed.
	Failed  bool                  `json:"failed,omitempty"`
	Report  *gc.Report            `json:"report,omitempty"`
	Logs    *gc.PruneReport       `json:"logs,omitempty"`
	Uploads *collect.UploadReport `json:"uploads,omitempty"`
}

func (c *cli) gcCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "gc",
		Short: "Delete what nobody can read or need any more",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry gc run [--dry-run]")
		},
	}
	var from bucketFlags
	var dryRun bool
	var grace, every time.Duration
	var parallel int
	var listen string
	run := &cobra.Command{
		Use:   "run",
		Short: "Run one garbage collection and report what went and why",
		Long: `Delete the segments whose records are all trimmed and those that no commit
names and none ever can. In a cluster created with gc.prune_chain, delete old
commit records and checkpoints next, after replaying them. Then abort
multipart uploads older than a day. The bucket comes from --config (or
PIPBERRY_* overrides); --dir plans over a snapshot directory. --dry-run only
reports. Any number of runs may overlap, so run it from as many schedules as
you like, about once a day. With --every it stays up, runs that often and serves
/metrics on --listen, with the certificate and the tokens of the server section.

Only this command deletes, so it takes credentials of its own from
PIPBERRY_GC_ACCESS_KEY and PIPBERRY_GC_SECRET_KEY, or else those of the
agents. Exit status is 1 when the run ended early or a delete failed.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			switch {
			case grace < 0 || parallel < 0 || every < 0:
				return usagef("--grace, --parallel and --every must not be negative")
			case listen != "" && every == 0:
				return usagef("--listen needs --every")
			}
			opts := collect.Options{Grace: grace, DryRun: dryRun, Parallel: parallel}
			b, cfg, err := c.collectorBucket(cmd, from, &opts, cmd.Flags().Changed("grace"))
			if err != nil {
				return err
			}
			defer b.close()
			once := func(m *collect.Meters) (collect.Outcome, error) {
				if err := c.collectorCluster(cmd.Context(), b.store, cfg.Cluster, &opts); err != nil {
					return collect.Outcome{}, err
				}
				// The uploads are nil if the store cannot tell.
				uploads, _ := b.store.(store.Uploads)
				return c.collect(cmd, b.store, uploads, opts, m)
			}
			if every == 0 {
				_, err := once(collect.NewMeters())
				return err
			}
			return c.collectEvery(cmd.Context(), every, listen, cfg, b, once)
		},
	}
	f := run.Flags()
	from.add(run)
	f.BoolVar(&dryRun, "dry-run", false, "report what would go and delete nothing")
	f.DurationVar(&grace, "grace", 0, "spare segments younger than this (default gc.grace, 24h)")
	f.IntVar(&parallel, "parallel", gc.DefaultParallel, "requests at once")
	f.DurationVar(&every, "every", 0, "stay up and run this often")
	f.StringVar(&listen, "listen", "", "with --every, serve /metrics and /healthz here")
	root.AddCommand(run)
	return root
}

// collectEvery runs once after another until ctx ends. One that fails leaves
// its work to the next.
func (c *cli) collectEvery(ctx context.Context, every time.Duration, listen string, cfg config.Config, b *bucket, once func(*collect.Meters) (collect.Outcome, error)) error {
	meters := collect.NewMeters()
	if listen != "" {
		sources, err := b.metrics()
		if err != nil {
			return err
		}
		log := server.NewLogger(c.stderr, cmp.Or(cfg.Telemetry.LogFormat, server.LogText), cfg.Telemetry.LogLevel)
		tokens, secure, err := c.guarded(cfg.Server, log)
		if err != nil {
			return err
		}
		ln, err := net.Listen("tcp", listen)
		if err != nil {
			return err
		}
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", tokens.Scrape(nil, append(sources, meters.Metrics)...))
		mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
		srv := server.NewHTTPServer(listen, mux, secure, log)
		go func() { _ = server.Serve(srv, ln) }()
		defer srv.Close()
	}
	next := time.NewTicker(every)
	defer next.Stop()
	for {
		out, err := once(meters)
		if ctx.Err() != nil {
			return nil
		}
		meters.Ran(out, time.Now())
		if err != nil {
			fmt.Fprintf(c.stderr, "pipberry: %v\n", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-next.C:
		}
	}
}

// collectorCluster fills in what the cluster's record says.
func (c *cli) collectorCluster(ctx context.Context, s store.Store, cluster string, opts *collect.Options) error {
	ctx, cancel := context.WithTimeout(ctx, gc.DefaultStall)
	defer cancel()
	info, err := clusterInfo(ctx, s)
	switch {
	case err != nil:
		return err
	case info == nil:
		return fmt.Errorf("there is no %s, so no cluster to collect in", format.ClusterKey())
	case cluster != "" && cluster != info.Cluster:
		return fmt.Errorf("the bucket holds cluster %s and the config is for %s", info.Cluster, cluster)
	}
	opts.Cluster, opts.Stride = info.Cluster, info.PruneStride
	return nil
}

// collectorBucket opens the bucket with the collector's credentials and
// fills in what the config says.
func (c *cli) collectorBucket(cmd *cobra.Command, f bucketFlags, opts *collect.Options, graceSet bool) (b *bucket, cfg config.Config, err error) {
	if f.root != "" {
		if f.path != "" {
			return nil, cfg, usagef("--dir and --config are exclusive")
		}
		if !opts.DryRun {
			return nil, cfg, usagef("a snapshot directory is read only: pass --dry-run")
		}
		if !graceSet {
			opts.Grace = gc.DefaultGrace
		}
		s, err := dir.New(f.root)
		return &bucket{store: s, close: func() {}}, cfg, err
	}
	if cfg, err = config.Load(f.path, c.environ); err != nil {
		return nil, cfg, usageError{err}
	}
	if cfg.Storage.Provider == "memory" {
		return nil, cfg, usagef("an in-memory store lives inside its agent; use --dir or an s3 config")
	}
	if err := c.collectorKeys(); err != nil {
		return nil, cfg, err
	}
	if !graceSet {
		opts.Grace = cfg.GC.Grace.D()
	}
	b, err = c.openStore(cmd.Context(), cfg, access{allowSpend: f.allowSpend, allowUnsafe: f.allowUnsafe, needs: looking})
	return b, cfg, err
}

// collectorKeys has the store opened with the keys of the collector, if it has
// any of its own.
func (c *cli) collectorKeys() error {
	key, secret := c.getenv("PIPBERRY_GC_ACCESS_KEY", ""), c.getenv("PIPBERRY_GC_SECRET_KEY", "")
	switch {
	case (key == "") != (secret == ""):
		return usagef("set both PIPBERRY_GC_ACCESS_KEY and PIPBERRY_GC_SECRET_KEY, or neither")
	case key != "":
		c.environ = append([]string{"PIPBERRY_S3_ACCESS_KEY=" + key, "PIPBERRY_S3_SECRET_KEY=" + secret}, c.environ...)
	}
	return nil
}

func (c *cli) collect(cmd *cobra.Command, s store.Store, uploads store.Uploads, opts collect.Options, m *collect.Meters) (out collect.Outcome, err error) {
	enc := json.NewEncoder(c.stdout)
	line := func(l gcLine, text string, args ...any) {
		if c.json {
			_ = enc.Encode(l)
		} else {
			fmt.Fprintf(c.stdout, text+"\n", args...)
		}
	}
	does := func(verb, past string) string {
		if opts.DryRun {
			return "would " + verb
		}
		return past
	}
	opts.OnVerdict = func(v gc.Verdict) {
		m.Verdict(v)
		did := does("delete", "deleted")
		switch {
		case v.Failed:
			did = "failed to delete"
		case !v.Why.Goes():
			did = "keeps"
		}
		why := string(v.Why)
		if v.Detail != "" {
			why += ": " + v.Detail
		}
		line(gcLine{Segment: v.Key, Bytes: v.Bytes, Why: string(v.Why), Detail: v.Detail, Failed: v.Failed}, "%s %s (%v), %s", did, v.Key, config.Size(v.Bytes), why)
	}
	opts.OnPruned = func(l gc.Pruned) {
		out := gcLine{Log: l.CG, Records: l.Records, Checkpoints: l.Checkpoints, Below: l.Below, Detail: l.Kept, Failed: l.Failed > 0}
		if l.Kept != "" {
			line(out, "keeps the whole log of %s: %s", l.CG, l.Kept)
			return
		}
		did := does("prune", "pruned")
		if l.Failed > 0 {
			did = "failed to delete all of"
		}
		line(out, "%s %d records and %d checkpoints of %s before record %d", did, l.Records, l.Checkpoints, l.CG, l.Below)
	}
	opts.OnAlert = func(a core.Alert) { fmt.Fprintf(c.stderr, "pipberry: %s: %s\n", a.Code, a.Reason) }
	if out.Segments, err = collect.Segments(cmd.Context(), s, opts); err != nil {
		return out, err
	}
	code, early := out.Segments.Code, out.Segments.Reason
	if opts.Stride != 0 && code == core.OK {
		r, err := collect.Logs(cmd.Context(), s, opts)
		if err != nil {
			return out, err
		}
		out.Logs, code, early = &r, r.Code, r.Reason
	}
	if uploads != nil && code == core.OK {
		r := collect.AbortUploads(cmd.Context(), uploads, time.Now(), opts.DryRun, func(u store.Upload, failure string) {
			did := does("abort", "aborted")
			if failure != "" {
				did = "failed to abort"
			}
			line(gcLine{Upload: u.Key, ID: u.ID, Detail: failure, Failed: failure != ""}, "%s the upload of %s started %s", did, u.Key, u.Started.UTC().Format(time.RFC3339))
		})
		out.Uploads = &r
	}
	if c.json {
		err = enc.Encode(gcLine{Report: &out.Segments, Logs: out.Logs, Uploads: out.Uploads})
	} else {
		err = c.printCollection(out.Segments, out.Logs, out.Uploads, does("delete", "deleted"), does("prune", "pruned"))
	}
	switch {
	case err != nil:
	case code != core.OK:
		err = exitError{code: 1, msg: "pipberry gc: the run ended early: " + early}
	case !out.Clean():
		err = exitError{code: 1, msg: "pipberry gc: not everything could be deleted; the next run tries again"}
	}
	return out, err
}

func (c *cli) printCollection(r gc.Report, logs *gc.PruneReport, ups *collect.UploadReport, deleted, pruned string) error {
	of := func(n gc.Count) string { return fmt.Sprintf("%d (%v)", n.Segments, config.Size(n.Bytes)) }
	tw := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
	groups := r.Groups
	if logs != nil {
		groups = max(groups, logs.Groups)
	}
	fmt.Fprintf(tw, "groups\t%d\n", groups)
	fmt.Fprintf(tw, "kept\t%s live, %s open slot, %s unreadable\n", of(r.Live), of(r.Open), of(r.Unreadable))
	fmt.Fprintf(tw, "%s\t%s orphans, %s trimmed\n", deleted, of(r.Orphans), of(r.Trimmed))
	reqs := r.Requests
	if logs != nil {
		fmt.Fprintf(tw, "%s\t%d records, %d checkpoints", pruned, logs.Records, logs.Checkpoints)
		if logs.Kept > 0 {
			fmt.Fprintf(tw, ", kept %d logs whole", logs.Kept)
		}
		fmt.Fprintln(tw)
		reqs.List, reqs.Get, reqs.Delete = reqs.List+logs.Requests.List, reqs.Get+logs.Requests.Get, reqs.Delete+logs.Requests.Delete
	}
	if ups != nil {
		if ups.Reason != "" {
			fmt.Fprintf(tw, "uploads\tnot checked: %s\n", ups.Reason)
		} else {
			fmt.Fprintf(tw, "uploads\t%d abandoned, %d younger than a day\n", ups.Abandoned, ups.Young)
		}
	}
	fmt.Fprintf(tw, "requests\t%d lists, %d gets, %d deletes\n", reqs.List, reqs.Get, reqs.Delete)
	return tw.Flush()
}
