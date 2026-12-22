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
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	rt "github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

const cluster = "bench"

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "verifybench:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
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
	if !s3.Local(*endpoint) {
		return fmt.Errorf("refusing non-local endpoint %q", *endpoint)
	}
	objects, err := fill(ctx, *groups, *commits)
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
		c := s3.Config{
			Endpoint: *endpoint, Bucket: "pipberry-test", PathStyle: true, AccessKey: "pipberry", SecretKey: "pipberry-local-only",
			Prefix: "bench/" + time.Now().UTC().Format("20060102T150405.000000000"),
		}
		if err := upload(ctx, c, objects); err != nil {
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

// fill has one writer per group commit appends of a few small records, each
// with a segment of its own: the most objects a log can have per record.
func fill(ctx context.Context, groups, commits int) (map[string][]byte, error) {
	s := memory.New(memory.Config{})
	r := rt.New(rt.Config{Store: s, NewEnv: func(string) env.Env { return env.NewSystem() }})
	defer r.Close()
	errs := make([]error, groups)
	var wg sync.WaitGroup
	for g := range groups {
		wg.Go(func() { errs[g] = write(ctx, r, uint32(g), commits) })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	r.Close()
	objects := s.Snapshot()
	return objects, audit.Complete(objects, cluster, producer.Config{}, sim.Topic{Name: "orders", Partitions: uint32(groups), CGSize: 1})
}

func write(ctx context.Context, r *rt.Runtime, g uint32, commits int) error {
	w, err := writer.New(writer.Config{
		Cluster: cluster, CG: fmt.Sprintf("orders.g%d", g), Agent: "bench-1", Partitions: []format.PartitionRef{{Topic: "orders", Partition: g}},
		MaxBatchDelay: time.Millisecond, CheckpointEvery: 1000,
	}, nil)
	if err != nil {
		return err
	}
	a, err := r.Spawn(fmt.Sprintf("writer%d", g), w)
	if err != nil {
		return err
	}
	value := []byte(strings.Repeat("v", 200))
	for seq := range commits {
		res, err := a.Call(ctx, writer.Produce{Topic: "orders", Partition: g, Producer: format.UUID{0x01, 0x95, 15: byte(g + 1)}, Seq: uint64(seq), Records: []format.Record{{Value: value}, {Value: value}}})
		if err != nil {
			return err
		}
		if got := res.(writer.Result); got.Code != core.Committed {
			return fmt.Errorf("append %d: %+v", seq, got)
		}
	}
	return nil
}

func upload(ctx context.Context, c s3.Config, objects map[string][]byte) error {
	s, err := s3.New(ctx, c)
	if err != nil {
		return err
	}
	if err := s.EnsureBucket(ctx); err != nil {
		return err
	}
	keys := make(chan string)
	errs := make([]error, 64)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() {
			for key := range keys {
				if r := s.Put(ctx, store.PutRequest{Key: key, Body: objects[key], Cond: store.Unconditional()}); r.Outcome != store.OK {
					errs[i] = fmt.Errorf("put %s: %v", key, r)
				}
			}
		})
	}
	for key := range objects {
		keys <- key
	}
	close(keys)
	wg.Wait()
	return errors.Join(errs...)
}
