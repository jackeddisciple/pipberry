package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/budget"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	"github.com/jackeddisciple/pipberry/internal/storetest"
	"github.com/jackeddisciple/pipberry/profiles"
)

type checkFlags struct {
	memory, profile, endpoint, region, bucket, prefix, config string
	pathStyle, allowSpend, allowUnsafe, dryRun, json          bool
	seed                                                      uint64
}

func (c *cli) storageCmd() *cobra.Command {
	storage := &cobra.Command{
		Use:   "storage",
		Short: "Check a bucket, and who may do what in it",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry storage check|policy|credentials|rights [flags]")
		},
	}
	var f checkFlags
	check := &cobra.Command{
		Use:   "check",
		Short: "Probe C1 to C7 against a bucket, print a verdict and the requests used",
		Args:  noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			f.json = c.json
			return c.storageCheck(cmd, f)
		},
	}
	fs := check.Flags()
	fs.StringVar(&f.memory, "memory", "", "check an in-memory store with this profile: "+strings.Join(memoryProfiles(), ", "))
	fs.StringVar(&f.config, "config", "", "take the bucket, endpoint, prefix and profile from this pipberry.yaml")
	fs.StringVar(&f.profile, "profile", "", "capability profile, built in ("+strings.Join(profiles.Names(), ", ")+") or a file; refuses providers marked unsupported")
	fs.StringVar(&f.endpoint, "endpoint", "", "S3 endpoint URL (default: the profile's endpoint)")
	fs.StringVar(&f.region, "region", s3.DefaultRegion, "S3 region")
	fs.StringVar(&f.bucket, "bucket", "", "bucket to check")
	fs.StringVar(&f.prefix, "prefix", "", "key prefix; the check writes and then removes objects under <prefix>/storage-check/")
	fs.BoolVar(&f.pathStyle, "path-style", false, "path-style bucket addressing, as MinIO needs")
	fs.BoolVar(&f.allowSpend, "allow-spend", false, "allow requests to a non-local endpoint, which the provider may bill")
	fs.BoolVar(&f.allowUnsafe, "allow-unsafe", false, "check a provider whose profile says unsupported")
	fs.BoolVar(&f.dryRun, "dry-run", false, "print the projected requests and send nothing")
	fs.Uint64Var(&f.seed, "seed", 1, "seed for --memory")
	storage.AddCommand(check)
	storage.AddCommand(c.roleCmds()...)
	return storage
}

// fromConfig fills what the flags left unset from a config file.
func (c *cli) fromConfig(cmd *cobra.Command, f checkFlags) (checkFlags, error) {
	cfg, err := config.Load(f.config, c.environ)
	if err != nil {
		return f, usageError{err}
	}
	set := cmd.Flags().Changed
	if cfg.Storage.Provider == "memory" {
		if !set("memory") {
			f.memory = memory.S3Strong.String()
		}
		return f, nil
	}
	pick := func(flag string, dst *string, v string) {
		if !set(flag) {
			*dst = v
		}
	}
	pick("endpoint", &f.endpoint, cfg.Storage.Endpoint)
	pick("region", &f.region, cfg.Storage.Region)
	pick("bucket", &f.bucket, cfg.Storage.Bucket)
	pick("prefix", &f.prefix, cfg.Storage.Prefix)
	pick("profile", &f.profile, cfg.Storage.Profile)
	if !set("path-style") {
		f.pathStyle = cfg.Storage.PathStyle
	}
	return f, nil
}

func (c *cli) storageCheck(cmd *cobra.Command, f checkFlags) error {
	if f.config != "" {
		var err error
		if f, err = c.fromConfig(cmd, f); err != nil {
			return err
		}
	}
	cfg, err := config.Load(f.config, c.environ)
	if err != nil {
		return usageError{err}
	}
	tgt, notes, code := resolveTarget(f, cfg.Budget)
	if code != 0 {
		return exitError{code: code, msg: "pipberry storage check: " + strings.Join(notes, "; ")}
	}
	ctx := cmd.Context()
	stdout, stderr := c.stdout, c.stderr

	projected, _ := probe(ctx, shadow(tgt), nil)
	res := checkResult{Target: tgt.name, Projected: projected.usage, Notes: notes}
	if f.dryRun {
		res.Verdict = "dry run, nothing sent"
		res.OK = true
		return exitCode(res.print(f.json, stdout, stderr))
	}
	if !f.json {
		fmt.Fprintf(stdout, "checking %s\nprojected requests: %v\n", tgt.name, projected.usage)
	}
	var meter *store.Meter
	if tgt.billed != nil {
		tgt.billed.needs = budget.SpentOf(projected.usage)
		a, err := c.allow(*tgt.billed)
		if err != nil {
			return err
		}
		defer a.close()
		meter = a.meter
	}
	got, rep := probe(ctx, tgt, meter)
	res.fill(got, rep)
	if ctx.Err() != nil {
		res.OK, res.Verdict = false, "interrupted"
	}
	return exitCode(res.print(f.json, stdout, stderr))
}

func exitCode(code int) error {
	if code == 0 {
		return nil
	}
	return exitError{code: code}
}

func memoryProfiles() []string {
	var names []string
	for _, p := range memory.Profiles() {
		names = append(names, p.String())
	}
	return names
}

// target is what gets checked: a factory for fresh, empty fixtures.
type target struct {
	name    string
	fixture func(n int, m *store.Meter) (storetest.Fixture, error)
	remote  bool
	// billed is set for a store somebody bills for.
	billed *errand
}

func resolveTarget(f checkFlags, limits config.Budget) (target, []string, int) {
	var notes []string
	var prof *store.Profile
	if f.memory != "" {
		if f.profile != "" || f.endpoint != "" || f.bucket != "" {
			return target{}, []string{"--memory cannot be combined with --profile, --endpoint or --bucket"}, 2
		}
		p, err := memory.ParseProfile(f.memory)
		if err != nil {
			return target{}, []string{err.Error()}, 2
		}
		return memoryTarget(p, f.seed), nil, 0
	}
	endpoint := f.endpoint
	if f.profile != "" {
		var err error
		if prof, err = profiles.Load(f.profile); err != nil {
			return target{}, []string{err.Error()}, 2
		}
		unsafe, err := prof.Admit(f.allowUnsafe)
		if err != nil {
			return target{}, []string{fmt.Sprintf("%s: %v (pass --allow-unsafe to check it anyway)", prof.Provider, err)}, 1
		}
		if unsafe {
			notes = append(notes, prof.Provider+" is marked unsupported for authoritative mode")
		}
		if endpoint == "" {
			endpoint = prof.Endpoint
		}
	}
	if f.bucket == "" {
		return target{}, []string{"--bucket is required (or --memory <profile>)"}, 2
	}
	tgt := s3Target(f, endpoint)
	switch {
	case s3.Local(endpoint) || f.dryRun:
	case !f.allowSpend:
		return target{}, []string{refuseRemote(endpoint).Error()}, 2
	case limits.Enabled.For(false):
		if prof == nil {
			prof, _ = profiles.At(endpoint)
		}
		if prof == nil {
			return target{}, []string{fmt.Sprintf("nobody knows what %s bills: name the provider with --profile, built in or a file", endpoint)}, 2
		}
		tgt.billed = &errand{profile: prof, bucket: f.bucket, limits: limits, about: "the check"}
	}
	return tgt, notes, 0
}

func memoryTarget(p memory.Profile, seed uint64) target {
	factory := storetest.MemoryFactory(p, seed)
	return target{
		name:    "memory store, profile " + p.String(),
		fixture: func(int, *store.Meter) (storetest.Fixture, error) { return factory(nil), nil },
	}
}

// shadow is a correct in-memory store shaped like tgt, so probing it sends
// the requests tgt will receive: a real store cannot lose quorum on demand,
// so those cases skip, and its scratch objects are removed afterwards.
func shadow(tgt target) target {
	m := memoryTarget(memory.S3Strong, 1)
	if tgt.remote {
		inner := m.fixture
		m.remote = true
		m.fixture = func(n int, _ *store.Meter) (storetest.Fixture, error) {
			fx, err := inner(n, nil)
			fx.Degrade = nil
			return fx, err
		}
	}
	return m
}

func s3Target(f checkFlags, endpoint string) target {
	var nonce [4]byte
	_, _ = rand.Read(nonce[:])
	root := strings.Trim(f.prefix+"/storage-check/"+time.Now().UTC().Format("20060102T150405")+"-"+hex.EncodeToString(nonce[:]), "/")
	name := fmt.Sprintf("s3 bucket %s under %s/", f.bucket, root)
	if endpoint != "" {
		name += " at " + endpoint
	}
	return target{
		name:   name,
		remote: true,
		fixture: func(n int, m *store.Meter) (storetest.Fixture, error) {
			s, err := s3.New(context.Background(), s3.Config{
				Meter:     m,
				Endpoint:  endpoint,
				Region:    f.region,
				Bucket:    f.bucket,
				Prefix:    fmt.Sprintf("%s/%02d", root, n),
				PathStyle: f.pathStyle,
				AccessKey: os.Getenv("PIPBERRY_S3_ACCESS_KEY"),
				SecretKey: os.Getenv("PIPBERRY_S3_SECRET_KEY"),
			})
			return storetest.Fixture{Store: s}, err
		},
	}
}

type probed struct {
	usage    store.Usage
	leftover int
}

// probe runs the suite with a fresh fixture per case, removes what each case
// wrote, and sums the requests every fixture sent.
func probe(ctx context.Context, tgt target, m *store.Meter) (probed, storetest.Report) {
	var stores []store.Store
	rep := storetest.Suite{New: func(t storetest.T) storetest.Fixture {
		fx, err := tgt.fixture(len(stores)+1, m)
		if err != nil {
			t.Fatalf("%v", err)
		}
		stores = append(stores, fx.Store)
		return fx
	}}.Check(ctx)
	var out probed
	for _, s := range stores {
		if tgt.remote {
			out.leftover += clean(ctx, s)
		}
		if u, ok := s.(interface{ Usage() store.Usage }); ok {
			out.usage = out.usage.Add(u.Usage())
		}
	}
	return out, rep
}

func clean(ctx context.Context, s store.Store) int {
	r := store.ListAll(ctx, s, store.ListRequest{})
	if r.Outcome != store.OK {
		return 1
	}
	left := 0
	for _, k := range r.Keys() {
		if s.Delete(ctx, k).Outcome != store.OK {
			left++
		}
	}
	return left
}

type checkResult struct {
	Target       string        `json:"target"`
	OK           bool          `json:"ok"`
	Verdict      string        `json:"verdict"`
	Notes        []string      `json:"notes,omitempty"`
	Capabilities []capResult   `json:"capabilities,omitempty"`
	Failures     []caseFailure `json:"failures,omitempty"`
	Projected    store.Usage   `json:"projected_requests"`
	Used         store.Usage   `json:"used_requests"`
	Leftover     int           `json:"leftover_objects,omitempty"`
}

type capResult struct {
	Cap     storetest.Capability `json:"capability"`
	Pass    int                  `json:"pass"`
	Fail    int                  `json:"fail"`
	Skip    int                  `json:"skip"`
	Skipped string               `json:"skipped_because,omitempty"`
}

type caseFailure struct {
	Case     string   `json:"case"`
	Messages []string `json:"messages"`
}

func (r *checkResult) fill(got probed, rep storetest.Report) {
	r.Used, r.Leftover = got.usage, got.leftover
	caps := storetest.Capabilities()
	r.Capabilities = make([]capResult, len(caps))
	byCap := map[storetest.Capability]*capResult{}
	for i, c := range caps {
		r.Capabilities[i].Cap = c
		byCap[c] = &r.Capabilities[i]
	}
	for _, cr := range rep.Results {
		c := byCap[cr.Cap]
		switch cr.Status {
		case storetest.Pass:
			c.Pass++
		case storetest.Fail:
			c.Fail++
			r.Failures = append(r.Failures, caseFailure{Case: cr.Name, Messages: cr.Messages})
		case storetest.Skip:
			c.Skip++
			if len(cr.Messages) > 0 {
				c.Skipped = cr.Messages[0]
			}
		}
	}
	r.OK, r.Verdict = verdict(r.Capabilities)
	if r.Leftover > 0 {
		r.OK = false
		r.Notes = append(r.Notes, fmt.Sprintf("%d objects could not be removed", r.Leftover))
	}
}

// verdict passes a store whose only failures are LIST lag: readers never
// trust LIST, so lag costs extra GETs and nothing else.
func verdict(caps []capResult) (bool, string) {
	var failed []string
	safety, listOnly := false, true
	for _, c := range caps {
		if c.Fail == 0 {
			continue
		}
		failed = append(failed, string(c.Cap))
		safety = safety || c.Cap == storetest.C1 || c.Cap == storetest.C2
		listOnly = listOnly && c.Cap == storetest.C4
	}
	switch {
	case len(failed) == 0:
		return true, "compatible"
	case listOnly:
		return true, "compatible, but LIST lags behind writes: heads are found with extra GETs"
	case safety:
		return false, "incompatible: " + strings.Join(failed, ", ") + " failed, so the commit point cannot be trusted and authoritative mode is refused"
	default:
		return false, "incompatible: " + strings.Join(failed, ", ") + " failed"
	}
}

func (r checkResult) print(asJSON bool, stdout, stderr io.Writer) int {
	code := 0
	if !r.OK {
		code = 1
	}
	if asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(r); err != nil {
			fmt.Fprintf(stderr, "pipberry storage check: %v\n", err)
			return 1
		}
		return code
	}
	if len(r.Capabilities) == 0 {
		fmt.Fprintf(stdout, "checking %s\nprojected requests: %v\n", r.Target, r.Projected)
	}
	for _, c := range r.Capabilities {
		state := "pass"
		if c.Fail > 0 {
			state = "FAIL"
		}
		line := fmt.Sprintf("  %-6s %-5s %d/%d", c.Cap, state, c.Pass, c.Pass+c.Fail+c.Skip)
		if c.Skip > 0 {
			line += fmt.Sprintf("  (%d skipped: %s)", c.Skip, c.Skipped)
		}
		fmt.Fprintln(stdout, line)
	}
	for _, f := range r.Failures {
		fmt.Fprintf(stdout, "  failed %s: %s\n", f.Case, strings.Join(f.Messages, "; "))
	}
	for _, n := range r.Notes {
		fmt.Fprintf(stdout, "note: %s\n", n)
	}
	fmt.Fprintf(stdout, "verdict: %s\n", r.Verdict)
	if len(r.Capabilities) > 0 {
		fmt.Fprintf(stdout, "requests used: %v\n", r.Used)
	}
	return code
}
