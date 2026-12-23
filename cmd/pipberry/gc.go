package main

import (
	"encoding/json"
	"fmt"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/collect"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/dir"
)

// gcLine is one line of gc run --json: a segment or an upload that is not
// live, and at the end the report.
type gcLine struct {
	Segment string `json:"segment,omitempty"`
	Upload  string `json:"upload,omitempty"`
	ID      string `json:"id,omitempty"`
	Bytes   int64  `json:"bytes,omitempty"`
	Why     string `json:"why,omitempty"`
	Detail  string `json:"detail,omitempty"`
	// Failed: the delete was not confirmed.
	Failed  bool                  `json:"failed,omitempty"`
	Report  *gc.Report            `json:"report,omitempty"`
	Uploads *collect.UploadReport `json:"uploads,omitempty"`
}

func (c *cli) gcCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "gc",
		Short: "Delete what trims let go of and what no commit ever named",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry gc run [--dry-run]")
		},
	}
	var bucket bucketFlags
	var dryRun bool
	var grace time.Duration
	var parallel int
	run := &cobra.Command{
		Use:   "run",
		Short: "Run one garbage collection and report what went and why",
		Long: `Delete the segments whose records are all trimmed and those that no commit
names and none ever can, then abort multipart uploads older than a day. The
bucket comes from --config (or PIPBERRY_* overrides); --dir plans over a
snapshot directory. --dry-run only reports. Any number of runs may overlap,
so run it from as many schedules as you like, about once a day.

Only this command deletes, so it takes credentials of its own from
PIPBERRY_GC_ACCESS_KEY and PIPBERRY_GC_SECRET_KEY, or else those of the
agents. Exit status is 1 when the run ended early or a delete failed.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if grace < 0 || parallel < 0 {
				return usagef("--grace and --parallel must not be negative")
			}
			opts := collect.Options{Grace: grace, DryRun: dryRun, Parallel: parallel}
			s, err := c.collectorStore(cmd, bucket, &opts, cmd.Flags().Changed("grace"))
			if err != nil {
				return err
			}
			return c.collect(cmd, s, opts)
		},
	}
	f := run.Flags()
	bucket.add(run)
	f.BoolVar(&dryRun, "dry-run", false, "report what would go and delete nothing")
	f.DurationVar(&grace, "grace", 0, "spare segments younger than this (default gc.grace, 24h)")
	f.IntVar(&parallel, "parallel", gc.DefaultParallel, "requests at once")
	root.AddCommand(run)
	return root
}

// collectorStore opens the bucket with the collector's credentials and
// fills in what the config says.
func (c *cli) collectorStore(cmd *cobra.Command, b bucketFlags, opts *collect.Options, graceSet bool) (store.Store, error) {
	if b.root != "" {
		if b.path != "" {
			return nil, usagef("--dir and --config are exclusive")
		}
		if !opts.DryRun {
			return nil, usagef("a snapshot directory is read only: pass --dry-run")
		}
		s, err := dir.New(b.root)
		if err != nil {
			return nil, err
		}
		if !graceSet {
			opts.Grace = gc.DefaultGrace
		}
		opts.Cluster, err = clusterOf(cmd, s)
		return s, err
	}
	cfg, err := config.Load(b.path, c.environ)
	if err != nil {
		return nil, usageError{err}
	}
	if cfg.Storage.Provider == "memory" {
		return nil, usagef("an in-memory store lives inside its agent; use --dir or an s3 config")
	}
	access, secret := c.getenv("PIPBERRY_GC_ACCESS_KEY", ""), c.getenv("PIPBERRY_GC_SECRET_KEY", "")
	switch {
	case (access == "") != (secret == ""):
		return nil, usagef("set both PIPBERRY_GC_ACCESS_KEY and PIPBERRY_GC_SECRET_KEY, or neither")
	case access != "":
		c.environ = append([]string{"PIPBERRY_S3_ACCESS_KEY=" + access, "PIPBERRY_S3_SECRET_KEY=" + secret}, c.environ...)
	}
	opts.Cluster = cfg.Cluster
	if !graceSet {
		opts.Grace = cfg.GC.Grace.D()
	}
	s, _, err := c.openStore(cmd.Context(), cfg.Storage, b.allowSpend, b.allowUnsafe)
	if err != nil {
		return nil, err
	}
	if budget, ok := budgetOf(cfg); ok {
		opts.Budget = &budget
	}
	return s, nil
}

func (c *cli) collect(cmd *cobra.Command, s store.Store, opts collect.Options) error {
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
	opts.OnAlert = func(a core.Alert) { fmt.Fprintf(c.stderr, "pipberry: %s: %s\n", a.Code, a.Reason) }
	rep, err := collect.Segments(cmd.Context(), s, opts)
	if err != nil {
		return err
	}
	var ups *collect.UploadReport
	if u, ok := s.(store.Uploads); ok && rep.Code == core.OK {
		r := collect.AbortUploads(cmd.Context(), u, time.Now(), opts.DryRun, func(u store.Upload, failure string) {
			did := does("abort", "aborted")
			if failure != "" {
				did = "failed to abort"
			}
			line(gcLine{Upload: u.Key, ID: u.ID, Detail: failure, Failed: failure != ""}, "%s the upload of %s started %s", did, u.Key, u.Started.UTC().Format(time.RFC3339))
		})
		ups = &r
	}
	if c.json {
		err = enc.Encode(gcLine{Report: &rep, Uploads: ups})
	} else {
		err = c.printCollection(rep, ups, does("delete", "deleted"))
	}
	switch {
	case err != nil:
		return err
	case rep.Code != core.OK:
		return exitError{code: 1, msg: "pipberry gc: the run ended early: " + rep.Reason}
	case rep.Failed > 0 || ups != nil && ups.Failed > 0:
		return exitError{code: 1, msg: "pipberry gc: not everything could be deleted; the next run tries again"}
	}
	return nil
}

func (c *cli) printCollection(r gc.Report, ups *collect.UploadReport, did string) error {
	of := func(n gc.Count) string { return fmt.Sprintf("%d (%v)", n.Segments, config.Size(n.Bytes)) }
	tw := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintf(tw, "groups\t%d\n", r.Groups)
	fmt.Fprintf(tw, "kept\t%s live, %s open slot, %s unreadable\n", of(r.Live), of(r.Open), of(r.Unreadable))
	fmt.Fprintf(tw, "%s\t%s orphans, %s trimmed\n", did, of(r.Orphans), of(r.Trimmed))
	if ups != nil {
		if ups.Reason != "" {
			fmt.Fprintf(tw, "uploads\tnot checked: %s\n", ups.Reason)
		} else {
			fmt.Fprintf(tw, "uploads\t%d abandoned, %d younger than a day\n", ups.Abandoned, ups.Young)
		}
	}
	fmt.Fprintf(tw, "requests\t%d lists, %d gets, %d deletes\n", r.Requests.List, r.Requests.Get, r.Requests.Delete)
	return tw.Flush()
}
