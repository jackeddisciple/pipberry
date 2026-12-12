package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	"github.com/jackeddisciple/pipberry/internal/storetest"
)

func runStorage(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "check" {
		fmt.Fprintln(stderr, "Usage: pipberry storage check [flags]")
		return 2
	}
	return runStorageCheck(args[1:], stdout, stderr)
}

type checkFlags struct {
	memory, profile, endpoint, region, bucket, prefix string
	pathStyle, allowSpend, allowUnsafe, dryRun, json  bool
	seed                                              uint64
}

func parseCheckFlags(args []string, stderr io.Writer) (checkFlags, error) {
	var f checkFlags
	fs := flag.NewFlagSet("pipberry storage check", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&f.memory, "memory", "", "check an in-memory store with this profile: "+strings.Join(memoryProfiles(), ", "))
	fs.StringVar(&f.profile, "profile", "", "capability profile file; refuses providers marked unsupported")
	fs.StringVar(&f.endpoint, "endpoint", "", "S3 endpoint URL (default: the profile's endpoint)")
	fs.StringVar(&f.region, "region", s3.DefaultRegion, "S3 region")
	fs.StringVar(&f.bucket, "bucket", "", "bucket to check")
	fs.StringVar(&f.prefix, "prefix", "", "key prefix; the check writes and then removes objects under <prefix>/storage-check/")
	fs.BoolVar(&f.pathStyle, "path-style", false, "path-style bucket addressing, as MinIO needs")
	fs.BoolVar(&f.allowSpend, "allow-spend", false, "allow requests to a non-local endpoint, which the provider may bill")
	fs.BoolVar(&f.allowUnsafe, "allow-unsafe", false, "check a provider whose profile says unsupported")
	fs.BoolVar(&f.dryRun, "dry-run", false, "print the projected requests and send nothing")
	fs.BoolVar(&f.json, "json", false, "print the result as JSON")
	fs.Uint64Var(&f.seed, "seed", 1, "seed for --memory")
	if err := fs.Parse(args); err != nil {
		return f, err
	}
	if fs.NArg() > 0 {
		return f, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return f, nil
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
	fixture func(n int) (storetest.Fixture, error)
	remote  bool
}

func runStorageCheck(args []string, stdout, stderr io.Writer) int {
	f, err := parseCheckFlags(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintf(stderr, "pipberry storage check: %v\n", err)
		return 2
	}
	tgt, notes, code := resolveTarget(f)
	if code != 0 {
		fmt.Fprintf(stderr, "pipberry storage check: %s\n", strings.Join(notes, "; "))
		return code
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	projected, _ := probe(ctx, shadow(tgt))
	res := checkResult{Target: tgt.name, Projected: projected.usage, Notes: notes}
	if f.dryRun {
		res.Verdict = "dry run, nothing sent"
		res.OK = true
		return res.print(f.json, stdout, stderr)
	}
	if !f.json {
		fmt.Fprintf(stdout, "checking %s\nprojected requests: %v\n", tgt.name, projected.usage)
	}
	got, rep := probe(ctx, tgt)
	res.fill(got, rep)
	if ctx.Err() != nil {
		res.OK, res.Verdict = false, "interrupted"
	}
	return res.print(f.json, stdout, stderr)
}

func resolveTarget(f checkFlags) (target, []string, int) {
	var notes []string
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
		prof, err := store.LoadProfile(f.profile)
		if err != nil {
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
	if !s3.Local(endpoint) && !f.allowSpend && !f.dryRun {
		where := endpoint
		if where == "" {
			where = "the AWS default endpoint"
		}
		return target{}, []string{fmt.Sprintf("refusing %s: requests to a non-local endpoint may be billed, pass --allow-spend", where)}, 2
	}
	return s3Target(f, endpoint), notes, 0
}

func memoryTarget(p memory.Profile, seed uint64) target {
	factory := storetest.MemoryFactory(p, seed)
	return target{
		name:    "memory store, profile " + p.String(),
		fixture: func(int) (storetest.Fixture, error) { return factory(nil), nil },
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
		m.fixture = func(n int) (storetest.Fixture, error) {
			fx, err := inner(n)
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
		fixture: func(n int) (storetest.Fixture, error) {
			s, err := s3.New(context.Background(), s3.Config{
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
func probe(ctx context.Context, tgt target) (probed, storetest.Report) {
	var stores []store.Store
	rep := storetest.Suite{New: func(t storetest.T) storetest.Fixture {
		fx, err := tgt.fixture(len(stores) + 1)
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
