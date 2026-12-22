// Command pipberry-verify audits a Pipberry bucket or snapshot from storage
// alone. It never writes to what it audits.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackeddisciple/pipberry/verifier"
	"github.com/jackeddisciple/pipberry/verifier/s3"
)

var version = "0.1.3"

const usage = `usage: pipberry-verify <target> [flags]
       pipberry-verify checks | version

Audit a Pipberry bucket from storage alone. The target is s3://bucket/prefix,
a snapshot directory, a .tar or .tar.gz of one, or - for a tar on standard
input. Nothing is ever written to it.

Exit codes: 0 no errors, 1 errors, 2 warnings with --strict, 3 the audit
could not run or finish.

Keys come from PIPBERRY_S3_ACCESS_KEY and PIPBERRY_S3_SECRET_KEY, or from
where AWS tools look for them.

`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(int(code))
}

type options struct {
	audit                 verifier.Options
	bucket                s3.Config
	quick, standard, deep bool
	sample                string
	strict, json, spend   bool
	report, state         string
	maxA, maxB            *uint64
}

func flags(o *options) *flag.FlagSet {
	f := flag.NewFlagSet("pipberry-verify", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	f.BoolVar(&o.quick, "quick", false, "only the cluster, the topics and the ends of every group")
	f.BoolVar(&o.standard, "standard", false, "all metadata and no segment, the default")
	f.BoolVar(&o.deep, "deep", false, "all metadata and every segment")
	f.StringVar(&o.sample, "deep-sample", "", "like --deep for a `share` of the segments, such as 1%")
	f.Uint64Var(&o.audit.SampleSeed, "sample-seed", 0, "pick another sample")
	f.BoolVar(&o.strict, "strict", false, "exit 2 if there are warnings")
	f.BoolVar(&o.json, "json", false, "print the report as JSON")
	f.StringVar(&o.report, "report", "", "also write the JSON report to this `file`")
	f.StringVar(&o.state, "state", "", "go on from what this local `file` says was checked, and update it")
	f.IntVar(&o.audit.Parallel, "parallel", verifier.DefaultParallel, "reads in flight at once")
	f.DurationVar(&o.audit.MaxSkew, "max-skew", verifier.DefaultMaxSkew, "how far commit times may run backwards")
	f.DurationVar(&o.audit.Grace, "gc-grace", verifier.DefaultGrace, "age below which a segment is young")
	f.StringVar(&o.bucket.Endpoint, "endpoint", "", "S3 endpoint `URL`, AWS if empty")
	f.StringVar(&o.bucket.Region, "region", "auto", "S3 region")
	f.BoolVar(&o.bucket.PathStyle, "path-style", false, "path-style bucket addressing, always on for a local endpoint")
	f.BoolVar(&o.spend, "allow-spend", false, "allow a non-local endpoint, which the provider may bill")
	limit := func(name string, to **uint64, about string) {
		f.Func(name, about, func(s string) error {
			n, err := strconv.ParseUint(s, 10, 64)
			*to = &n
			return err
		})
	}
	limit("max-class-a", &o.maxA, "most LIST requests, 0 for no limit; if not given 100000, and none on a local endpoint")
	limit("max-class-b", &o.maxB, "most GET requests, 0 for no limit; if not given 1000000, and none on a local endpoint")
	return f
}

// parse takes flags before and after the target.
func parse(f *flag.FlagSet, args []string) ([]string, error) {
	var rest []string
	for {
		if err := f.Parse(args); err != nil {
			return nil, err
		}
		if f.NArg() == 0 {
			return rest, nil
		}
		rest, args = append(rest, f.Arg(0)), f.Args()[1:]
	}
}

func run(ctx context.Context, args []string, env func(string) string, stdin io.Reader, stdout, stderr io.Writer) verifier.ExitCode {
	var o options
	f := flags(&o)
	fail := func(format string, args ...any) verifier.ExitCode {
		fmt.Fprintf(stderr, "pipberry-verify: "+format+"\n", args...)
		return verifier.ExitIncomplete
	}
	targets, err := parse(f, args)
	switch {
	case errors.Is(err, flag.ErrHelp):
		fmt.Fprint(stdout, usage)
		f.VisitAll(func(v *flag.Flag) {
			name, about := flag.UnquoteUsage(v)
			fmt.Fprintf(stdout, "  %-22s %s\n", strings.TrimSpace("--"+v.Name+" "+name), about)
		})
		return verifier.ExitOK
	case err != nil:
		return fail("%v", err)
	case len(targets) == 0:
		fmt.Fprint(stderr, usage)
		return verifier.ExitIncomplete
	case len(targets) > 1:
		return fail("one target at a time, not %q", targets)
	case targets[0] == "version":
		fmt.Fprintf(stdout, "pipberry-verify %s\n", version)
		return verifier.ExitOK
	case targets[0] == "checks":
		for _, c := range verifier.Checks() {
			deep := ""
			if c.Deep {
				deep = "deep"
			}
			fmt.Fprintf(stdout, "%s  %-7s  %-4s  %s\n", c.Code, c.Severity, deep, c.About)
		}
		return verifier.ExitOK
	}
	if err := o.mode(); err != nil {
		return fail("%v", err)
	}
	src, err := o.open(ctx, targets[0], env, stdin)
	if err != nil {
		return fail("%v", err)
	}
	o.audit.Version, o.audit.Target = version, targets[0]
	if o.state != "" {
		if o.audit.State, err = verifier.OpenState(o.state, o.bucket.Endpoint+targets[0]); err != nil {
			return fail("%v", err)
		}
	}
	r := verifier.Run(ctx, src, o.audit)
	r.Endpoint = o.bucket.Endpoint
	doc, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fail("%v", err)
	}
	doc = append(doc, '\n')
	if o.report != "" {
		if err := os.WriteFile(o.report, doc, 0o600); err != nil {
			return fail("%v", err)
		}
	}
	if o.json {
		_, err = stdout.Write(doc)
	} else {
		err = show(stdout, r)
	}
	if err != nil {
		return fail("%v", err)
	}
	return r.Exit(o.strict)
}

func (o *options) mode() error {
	o.audit.Mode = verifier.Standard
	n := 0
	for _, m := range []struct {
		on   bool
		mode verifier.Mode
	}{{o.quick, verifier.Quick}, {o.standard, verifier.Standard}, {o.deep || o.sample != "", verifier.Deep}} {
		if m.on {
			o.audit.Mode = m.mode
			n++
		}
	}
	if n > 1 {
		return errors.New("--quick, --standard and --deep exclude each other")
	}
	if o.sample == "" {
		return nil
	}
	number, percent := strings.CutSuffix(o.sample, "%")
	share, err := strconv.ParseFloat(number, 64)
	if percent {
		share /= 100
	}
	if err != nil || !(share > 0 && share <= 1) {
		return fmt.Errorf("--deep-sample %q is not a share between 0 and 100%%", o.sample)
	}
	o.audit.Sample = share
	return nil
}

func (o *options) open(ctx context.Context, target string, env func(string) string, stdin io.Reader) (verifier.Source, error) {
	switch {
	case target == "-":
		return verifier.ReadArchive(stdin)
	case strings.HasPrefix(target, "s3://"):
	case strings.HasSuffix(target, ".tar"), strings.HasSuffix(target, ".tar.gz"), strings.HasSuffix(target, ".tgz"):
		f, err := os.Open(target)
		if err != nil {
			return nil, err
		}
		defer func() { _ = f.Close() }()
		return verifier.ReadArchive(f)
	default:
		return verifier.OpenDirectory(target)
	}
	u, err := url.Parse(target)
	if err != nil {
		return nil, err
	}
	if u.Host == "" {
		return nil, fmt.Errorf("%s names no bucket", target)
	}
	c := &o.bucket
	c.Bucket, c.Prefix, c.Connections = u.Host, u.Path, o.audit.Parallel
	c.AccessKey, c.SecretKey = env("PIPBERRY_S3_ACCESS_KEY"), env("PIPBERRY_S3_SECRET_KEY")
	c.Budget = verifier.Requests{ClassA: 100_000, ClassB: 1_000_000}
	if s3.Local(c.Endpoint) {
		c.PathStyle, c.Budget = true, verifier.Requests{}
	}
	if o.maxA != nil {
		c.Budget.ClassA = *o.maxA
	}
	if o.maxB != nil {
		c.Budget.ClassB = *o.maxB
	}
	switch {
	case s3.Local(c.Endpoint):
	case !o.spend:
		where := c.Endpoint
		if where == "" {
			where = "AWS"
		}
		return nil, fmt.Errorf("refusing %s: requests to a non-local endpoint may be billed, pass --allow-spend", where)
	case strings.Contains(c.Endpoint, ".r2.cloudflarestorage.com"):
		o.audit.Prices = verifier.R2Prices
	default:
		o.audit.Prices = verifier.S3Prices
	}
	return s3.Open(ctx, *c)
}

// printable quotes what could do more to a terminal than be read.
func printable(s string) string {
	if q := strconv.Quote(s); q != `"`+s+`"` {
		return q
	}
	return s
}

func count(n uint64, what string) string {
	if n == 1 {
		return "1 " + what
	}
	return fmt.Sprintf("%d %ss", n, what)
}

func size(n uint64) string {
	v, unit := float64(n), 0
	for v >= 1024 && unit < 4 {
		v, unit = v/1024, unit+1
	}
	return fmt.Sprintf("%.4g %s", v, []string{"B", "KiB", "MiB", "GiB", "TiB"}[unit])
}

func show(w io.Writer, r *verifier.Report) error {
	var b strings.Builder
	line := func(name, format string, args ...any) {
		fmt.Fprintf(&b, "%-9s %s\n", name, fmt.Sprintf(format, args...))
	}
	s := r.Summary
	line("target", "%s", printable(r.Target))
	line("mode", "%s, cluster %s", r.Mode, printable(r.Cluster))
	line("checked", "%s, %s, %s, %s, %s", count(s.Groups, "group"), count(s.Records, "record"), count(s.Checkpoints, "checkpoint"), count(s.Topics, "topic"), count(s.Consumers, "consumer offset chain"))
	if r.Mode == verifier.Deep {
		line("segments", "%d of %d read, %s in all", s.SegmentsRead, s.Segments, size(r.BytesRead))
	}
	took := time.Duration(r.TookMs) * time.Millisecond
	line("took", "%v for %s, %.0f/s", took, count(r.ObjectsRead, "read"), float64(r.ObjectsRead)/max(took.Seconds(), 0.001))
	if r.Requests != (verifier.Requests{}) {
		line("requests", "%d LIST, %d GET, about $%.6f here and $%.6f at S3 list prices", r.Requests.ClassA, r.Requests.ClassB, r.EstimatedCostUSD, r.S3CostUSD)
	}
	for _, f := range r.Findings {
		at := ""
		if f.CG != "" {
			at = " " + printable(f.CG)
		}
		if f.CG != "" && f.Gen > 0 {
			at += fmt.Sprintf(" @%d", f.Gen)
		}
		fmt.Fprintf(&b, "\n%s %s%s\n  %s\n", f.Severity, f.Code, at, printable(f.Message))
		for i, key := range f.Keys {
			if i == 3 && len(f.Keys) > 4 {
				fmt.Fprintf(&b, "  and %d more\n", len(f.Keys)-i)
				break
			}
			fmt.Fprintf(&b, "  %s\n", printable(key))
		}
		fmt.Fprintf(&b, "  %s\n", f.Consequence)
	}
	if more := s.Errors + s.Warnings + s.Info - uint64(len(r.Findings)); more > 0 {
		fmt.Fprintf(&b, "\n%d more like these are counted and not listed\n", more)
	}
	if len(r.Findings) > 0 {
		b.WriteByte('\n')
	}
	result := "ok"
	if s.Errors+s.Warnings > 0 {
		result = count(s.Errors, "error") + ", " + count(s.Warnings, "warning")
	}
	if !r.Complete {
		result += ", incomplete: " + printable(r.Reason)
	}
	line("result", "%s", result)
	_, err := io.WriteString(w, b.String())
	return err
}
