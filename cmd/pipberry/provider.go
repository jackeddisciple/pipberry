package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/budget"
	"github.com/jackeddisciple/pipberry/internal/faultproxy"
	"github.com/jackeddisciple/pipberry/internal/providerlab"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	"github.com/jackeddisciple/pipberry/profiles"
)

// exitInconclusive is for runs that say nothing about the provider.
const exitInconclusive = 3

type labFlags struct {
	memory, profile, endpoint, region, bucket, prefix, toxiproxy, variant, degrade, note, out string
	pathStyle, versioned, create, dryRun                                                      bool
	suites                                                                                    []string
	params                                                                                    providerlab.Params
	caps                                                                                      store.Budget
	spend                                                                                     *float64
}

func (c *cli) providerCmd() *cobra.Command {
	provider := &cobra.Command{
		Use:   "provider",
		Short: "Run the provider lab",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry provider suites|test|report [flags]")
		},
	}
	provider.AddCommand(c.providerSuitesCmd(), c.providerTestCmd(), c.providerReportCmd())
	return provider
}

func (c *cli) providerSuitesCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "suites",
		Short: "List the suites, what passing means and what they send",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			type row struct {
				ID        string      `json:"id"`
				Name      string      `json:"name"`
				Criterion string      `json:"criterion"`
				Projected store.Usage `json:"projected_requests"`
			}
			var rows []row
			for _, s := range providerlab.Suites() {
				rows = append(rows, row{s.ID, s.Name, s.Criterion, s.Project(providerlab.DefaultParams())})
			}
			if c.json {
				return c.printJSON(rows)
			}
			for _, r := range rows {
				fmt.Fprintf(c.stdout, "%-7s %-34s %6d A %6d B  %s\n", r.ID, r.Name, r.Projected.ByClass(store.ClassA), r.Projected.ByClass(store.ClassB), r.Criterion)
			}
			return nil
		},
	}
}

func (c *cli) providerTestCmd() *cobra.Command {
	f := labFlags{params: providerlab.DefaultParams()}
	cmd := &cobra.Command{
		Use:   "test",
		Short: "Run the lab suites against a bucket or an in-memory store",
		Args:  noArgs,
		RunE:  func(cmd *cobra.Command, _ []string) error { return c.providerTest(cmd, f) },
	}
	flags := cmd.Flags()
	flags.StringVar(&f.memory, "memory", "", "test an in-memory store with this profile: "+strings.Join(memoryProfiles(), ", "))
	flags.StringVar(&f.profile, "profile", "", "capability profile of the provider, built in ("+strings.Join(profiles.Names(), ", ")+") or a file")
	flags.StringVar(&f.endpoint, "endpoint", "", "S3 endpoint URL (default: the profile's endpoint)")
	flags.StringVar(&f.region, "region", s3.DefaultRegion, "S3 region")
	flags.StringVar(&f.bucket, "bucket", "", "bucket to test, best one that holds nothing else")
	flags.StringVar(&f.prefix, "prefix", "", "key prefix; a run writes and then removes objects under <prefix>/provider-lab/<run>/")
	flags.BoolVar(&f.pathStyle, "path-style", false, "path-style bucket addressing, always on for a local endpoint")
	flags.BoolVar(&f.versioned, "versioned", false, "the bucket keeps versions: record that, and remove every version afterwards")
	flags.BoolVar(&f.create, "create-bucket", false, "create the bucket first, with versions if --versioned; local endpoints only")
	flags.StringSliceVar(&f.suites, "suites", nil, "suites to run, such as PL-01,PL-04 (default all)")
	flags.IntVar(&f.params.Trials, "trials", f.params.Trials, "trials of the race and read suites; the others scale with it")
	flags.IntVar(&f.params.Writers, "writers", f.params.Writers, "writers in a race")
	flags.IntVar(&f.params.Ramp, "ramp", f.params.Ramp, "highest PUTs per second PL-11 tries, 0 to skip it (default 400 if not local, 0 on AWS)")
	flags.DurationVar(&f.params.EndToEnd, "end-to-end", f.params.EndToEnd, "how long PL-15 keeps breaking things, 0 to skip it")
	flags.Uint64Var(&f.params.Seed, "seed", f.params.Seed, "seed for what the lab picks at random")
	flags.StringVar(&f.toxiproxy, "toxiproxy", c.getenv("PIPBERRY_TOXIPROXY", ""), "path of toxiproxy-server (default: next to pipberry, then PATH); or set PIPBERRY_TOXIPROXY")
	flags.StringVar(&f.degrade, "degrade", "", "`program` that takes replicas of the store away when run with on, and brings them back with off")
	flags.StringVar(&f.variant, "variant", "", "what sets this store apart from a plain bucket of the provider (default versioned with --versioned)")
	flags.Func("allow-spend", "the most `usd` this run may cost on a store that is not local; 0 is fine if the free tier covers it", func(s string) error {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil || !(v >= 0) {
			return errors.New("want an amount in US dollars, such as 0 or 0.50")
		}
		f.spend = &v
		return nil
	})
	flags.Uint64Var(&f.caps.ClassA, "max-class-a", 0, "most PUT and LIST requests (default: none if local, else 100000 or what the run needs)")
	flags.Uint64Var(&f.caps.ClassB, "max-class-b", 0, "most GET and HEAD requests (default: none if local, else 1000000 or what the run needs)")
	flags.BoolVar(&f.dryRun, "dry-run", false, "print the projected requests and send nothing")
	flags.StringVar(&f.note, "note", "", "text kept with the results, such as the server's version")
	flags.StringVar(&f.out, "out", "", "write the raw results to this new `file`")
	return cmd
}

func (c *cli) providerTest(cmd *cobra.Command, f labFlags) error {
	ctx := cmd.Context()
	suites, err := providerlab.Select(f.suites)
	if err != nil {
		return usageError{err}
	}
	if f.memory != "" && (f.profile != "" || f.endpoint != "" || f.bucket != "") {
		return usagef("--memory cannot be combined with --profile, --endpoint or --bucket")
	}
	l := &lab{}
	if f.memory != "" {
		p, err := memory.ParseProfile(f.memory)
		if err != nil {
			return usageError{err}
		}
		l.name, l.target = "memory store, profile "+p.String(), providerlab.Simulated(p, f.params.Seed)
		l.target.Verifier, _ = audit.Find(c.getenv("PIPBERRY_VERIFY", ""))
	} else if l, err = c.labBucket(cmd, &f); err != nil {
		return err
	}
	defer l.close()
	if err := f.params.Validate(); err != nil {
		return usageError{err}
	}

	if f.out != "" {
		if _, err := os.Lstat(f.out); !errors.Is(err, fs.ErrNotExist) {
			return usagef("%s exists, and raw results are never overwritten", f.out)
		}
	}

	projected := providerlab.Project(l.target, f.params, suites)
	ask := budget.Ask{Profile: l.profile, Projected: budget.SpentOf(projected), Caps: budget.Spent{ClassA: f.caps.ClassA, ClassB: f.caps.ClassB}, AllowedUSD: f.spend}
	ledger, err := c.ledger()
	if err != nil {
		return err
	}
	if !l.target.Local {
		book, err := ledger.Read()
		if err != nil {
			return err
		}
		ask.Used, ask.Month = book.Total(ledger.Month(), l.profile.Provider), book.Limit(l.profile)
	}
	plan, refused := providerlab.Agree(ask, l.target.Local)
	out := c.stdout
	if c.json {
		out = c.stderr
	}
	fmt.Fprintf(out, "testing %s, suites %s\nprojected requests: %v\n", l.name, providerlab.Revision(), projected)
	if !l.target.Local {
		fmt.Fprintf(out, "caps: %v\n", plan)
	}
	switch {
	case f.dryRun:
		fmt.Fprintln(out, "dry run, nothing sent")
		return nil
	case refused != nil:
		return exitError{code: 2, msg: "pipberry provider test: " + refused.Error()}
	}
	if !l.target.Local {
		// The lab counts for itself, so all it may send is booked up front.
		settle, err := ledger.Lend(budget.Key{Provider: l.profile.Provider, Bucket: f.bucket}, plan.Month, budget.Spent{ClassA: plan.Caps.ClassA, ClassB: plan.Caps.ClassB})
		if err != nil {
			return err
		}
		defer func() {
			if err := settle(budget.SpentOf(l.target.Meter.Usage())); err != nil {
				fmt.Fprintf(c.stderr, "warning: %v\n", err)
			}
		}()
	}
	if l.open != nil {
		if l.target, err = l.open(ctx, plan.Caps); err != nil {
			return err
		}
	}

	rec := providerlab.Record{
		Schema: providerlab.RecordSchema, Run: runID(), Provider: l.target.Provider, Variant: l.target.Variant, Endpoint: l.target.Endpoint, Simulated: l.target.Simulated,
		Note: f.note, Engine: version, SuiteRevision: providerlab.Revision(), Started: time.Now().UTC().Truncate(time.Second), Params: f.params, Projected: projected,
	}
	// One request that has to work, before the suites blame the provider.
	first, err := l.target.Open(ctx, providerlab.ClientConfig{Prefix: "provider-lab/" + rec.Run})
	if err != nil {
		return err
	}
	if r := first.List(ctx, store.ListRequest{Max: 1}); r.Outcome != store.OK {
		return exitError{code: exitInconclusive, msg: fmt.Sprintf("pipberry provider test: cannot list the bucket: %v", r)}
	}
	start := time.Now()
	for _, s := range suites {
		if ctx.Err() != nil {
			rec.Interrupted = true
			break
		}
		r := providerlab.Run(ctx, l.target, f.params, s, "provider-lab/"+rec.Run)
		rec.Results = append(rec.Results, r)
		printSuite(out, r)
	}
	rec.TookMs, rec.Used = time.Since(start).Milliseconds(), l.target.Meter.Usage()
	rec.Interrupted = rec.Interrupted || ctx.Err() != nil
	rec.Redact(l.target.Endpoint, f.bucket)

	fmt.Fprintf(out, "result: %s\nrequests used: %v\n", rec.Outcome(), rec.Used)
	if f.out != "" {
		if err := rec.Write(f.out); err != nil {
			return err
		}
		fmt.Fprintf(out, "raw results: %s\n", f.out)
	}
	if c.json {
		if err := c.printJSON(&rec); err != nil {
			return err
		}
	}
	return exitCode(map[providerlab.Status]int{providerlab.Fail: 1, providerlab.Inconclusive: exitInconclusive}[rec.Outcome()])
}

// lab is a target before anything was sent to it.
type lab struct {
	name    string
	profile *store.Profile
	target  providerlab.Target
	// open connects with the caps that were agreed on. Nil if there is
	// nothing to connect to.
	open  func(ctx context.Context, caps store.Budget) (providerlab.Target, error)
	proxy *faultproxy.Server
}

func (l *lab) close() {
	if l.proxy != nil {
		l.proxy.Close()
	}
}

func (c *cli) labBucket(cmd *cobra.Command, f *labFlags) (*lab, error) {
	switch {
	case f.profile == "":
		return nil, usagef("--profile is required, it names the provider and its prices (or --memory <profile>)")
	case f.bucket == "":
		return nil, usagef("--bucket is required")
	}
	p, err := profiles.Load(f.profile)
	if err != nil {
		return nil, usageError{err}
	}
	endpoint := cmp.Or(f.endpoint, p.Endpoint)
	local := s3.Local(endpoint)
	if !local && f.create {
		return nil, usagef("--create-bucket is for local endpoints, create the bucket of %s yourself", p.Provider)
	}
	if !local && !cmd.Flags().Changed("ramp") {
		// AWS throttles late and bills for each request on the way there.
		f.params.Ramp = min(f.params.Ramp, map[bool]int{false: 400}[endpoint == ""])
	}
	cfg := providerlab.BucketConfig{
		Provider: p.Provider, Versioned: f.versioned, AllowSpend: f.spend != nil,
		S3: s3.Config{
			Endpoint: endpoint, Region: f.region, Bucket: f.bucket, Prefix: f.prefix, PathStyle: f.pathStyle || local,
			AccessKey: c.getenv("PIPBERRY_S3_ACCESS_KEY", ""), SecretKey: c.getenv("PIPBERRY_S3_SECRET_KEY", ""),
		},
	}
	cfg.Variant = f.variant
	if f.degrade != "" {
		program, err := exec.LookPath(f.degrade)
		if err != nil {
			return nil, usageError{err}
		}
		cfg.Degrade = providerlab.Degrader(program)
	}
	l := &lab{profile: p, name: p.Provider + " at " + cmp.Or(endpoint, "the AWS default endpoint")}
	verifier, noVerifier := audit.Find(c.getenv("PIPBERRY_VERIFY", ""))
	toxiproxy, noProxy := faultproxy.Find(f.toxiproxy)
	if noProxy != nil && f.toxiproxy != "" {
		return nil, usageError{noProxy}
	}
	// The projection needs to know what will run, not a connection.
	if noProxy == nil {
		cfg.Proxy = &faultproxy.Proxy{}
	}
	target := func() providerlab.Target {
		t := providerlab.Bucket(cfg)
		if noVerifier == nil {
			t.Verifier = verifier
		}
		return t
	}
	l.target = target()
	l.open = func(ctx context.Context, caps store.Budget) (providerlab.Target, error) {
		cfg.Budget = caps
		if f.create {
			s, err := s3.New(ctx, cfg.S3)
			if err == nil {
				err = s.EnsureBucket(ctx)
			}
			if err == nil && f.versioned {
				err = s.EnableVersioning(ctx)
			}
			if err != nil {
				return providerlab.Target{}, err
			}
		}
		if noProxy != nil {
			return target(), nil
		}
		upstream, err := faultproxy.UpstreamOf(cmp.Or(endpoint, "https://s3."+f.region+".amazonaws.com"))
		if err != nil {
			return providerlab.Target{}, err
		}
		starting, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if l.proxy, err = faultproxy.Start(starting, toxiproxy); err != nil {
			return providerlab.Target{}, err
		}
		if cfg.Proxy, err = l.proxy.Proxy(starting, "store", upstream); err != nil {
			return providerlab.Target{}, err
		}
		return target(), nil
	}
	return l, nil
}

func runID() string {
	var nonce [4]byte
	_, _ = rand.Read(nonce[:])
	return time.Now().UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(nonce[:])
}

func printSuite(w io.Writer, r providerlab.Result) {
	fmt.Fprintf(w, "  %-7s %-13s %6d trials  %-34s %8v\n", r.Suite, r.Status, r.Trials, r.Name, (time.Duration(r.TookMs) * time.Millisecond).Round(10*time.Millisecond))
	const shown = 3
	for i, m := range r.Messages {
		if i == shown {
			fmt.Fprintf(w, "          %d violations in all\n", r.Violations)
			break
		}
		fmt.Fprintf(w, "          %s\n", m)
	}
	var facts []string
	for k := range r.Facts {
		facts = append(facts, k)
	}
	slices.Sort(facts)
	for _, k := range facts {
		fmt.Fprintf(w, "          %s: %s\n", strings.ReplaceAll(k, "_", " "), r.Facts[k])
	}
}
