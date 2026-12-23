// Command verifybench measures pipberry-verify on a local S3 endpoint: real
// writers fill a bucket, and the verifier audits it in every mode with more
// and more reads in flight. It refuses endpoints that could send a bill.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/tools/internal/bucket"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "verifybench:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) (err error) {
	f := flag.NewFlagSet("verifybench", flag.ContinueOnError)
	endpoint := f.String("endpoint", "http://127.0.0.1:19000", "a local S3 endpoint")
	program := f.String("verifier", "bin/pipberry-verify", "the verifier to measure")
	groups := f.Int("groups", 16, "commit groups")
	commits := f.Int("commits", 625, "appends per group")
	widths := f.String("parallel", "4,16,64,256", "reads in flight to try, or nothing to leave the endpoint out")
	rounds := f.Int("rounds", 3, "audits per row, of which the median counts")
	if err := f.Parse(args); err != nil {
		return err
	}
	c, err := bucket.Local(*endpoint)
	if err != nil {
		return err
	}
	objects, err := bucket.Spec{Groups: *groups, Commits: *commits, Value: 200, CheckpointEvery: 1000}.Fill(ctx)
	if err != nil {
		return err
	}
	bytes := 0
	for _, v := range objects {
		bytes += len(v)
	}
	fmt.Printf("%d objects, %d bytes, %s/%s, %d cores, %s\n\n", len(objects), bytes, runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
	fmt.Println("| Mode | In flight | Records | Objects read | Seconds | Objects/s | LIST | GET | S3 $ per 1M records | 1M records take |")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	if *widths != "" {
		s, err := bucket.Upload(ctx, c, objects)
		if s != nil {
			defer func() { err = errors.Join(err, bucket.Remove(ctx, s)) }()
		}
		if err != nil {
			return err
		}
		for _, mode := range []string{"quick", "standard", "deep"} {
			for w := range strings.SplitSeq(*widths, ",") {
				r, err := median(ctx, *rounds, func() (*audit.Report, error) {
					return audit.Local(ctx, *program, c, "--"+mode, "--parallel", w)
				})
				if err != nil {
					return err
				}
				row(r, mode, w)
			}
		}
	}
	r, err := median(ctx, *rounds, func() (*audit.Report, error) { return audit.Snapshot(ctx, *program, objects, "--deep") })
	if err != nil {
		return err
	}
	row(r, "deep, a tar", strconv.Itoa(64))
	return nil
}

func row(r *audit.Report, mode, width string) {
	secs := float64(r.TookMs) / 1000
	cost, long := "", ""
	if mode != "quick" {
		per := 1e6 / float64(r.Summary.Records)
		cost, long = fmt.Sprintf("%.2f", r.S3CostUSD*per), (time.Duration(secs*per) * time.Second).String()
	}
	fmt.Printf("| %s | %s | %d | %d | %.2f | %.0f | %d | %d | %s | %s |\n", mode, width, r.Summary.Records, r.ObjectsRead, secs, float64(r.ObjectsRead)/secs, r.Requests.ClassA, r.Requests.ClassB, cost, long)
}

func median(ctx context.Context, n int, audited func() (*audit.Report, error)) (*audit.Report, error) {
	var all []*audit.Report
	for range n {
		r, err := audited()
		if err != nil {
			return nil, err
		}
		if bad := r.Bad(); len(bad) > 0 || !r.Complete {
			return nil, fmt.Errorf("the bucket is not clean: %v %s", bad, r.Reason)
		}
		all = append(all, r)
	}
	slices.SortFunc(all, func(a, b *audit.Report) int { return cmp.Compare(a.TookMs, b.TookMs) })
	return all[n/2], ctx.Err()
}
