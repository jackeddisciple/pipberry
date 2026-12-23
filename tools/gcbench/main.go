// Command gcbench measures garbage collection on a local S3 endpoint: what a
// run gives back and what its requests cost, by how much of the bucket is
// orphaned and trimmed, and how much more several runs at once cost. Every
// bucket is audited afterwards. It refuses endpoints that could send a bill.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/collect"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/tools/internal/bucket"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "gcbench:", err)
		os.Exit(1)
	}
}

type bench struct {
	endpoint, verifier string
	spec               bucket.Spec
	rounds             int
}

func run(ctx context.Context, args []string) error {
	b := bench{spec: bucket.Spec{CheckpointEvery: 100, Stride: format.DefaultPruneStride}}
	f := flag.NewFlagSet("gcbench", flag.ContinueOnError)
	f.StringVar(&b.endpoint, "endpoint", "http://127.0.0.1:19000", "a local S3 endpoint")
	f.StringVar(&b.verifier, "verifier", "bin/pipberry-verify", "the verifier that audits each bucket")
	f.IntVar(&b.spec.Groups, "groups", 8, "commit groups")
	f.IntVar(&b.spec.Commits, "commits", 1000, "appends per group")
	f.IntVar(&b.spec.Value, "value", 1024, "bytes per record, of which an append has two")
	f.IntVar(&b.rounds, "rounds", 3, "runs per row, of which the median counts")
	orphans := f.String("orphans", "0,1,10", "orphans per 100 appends to try")
	trimmed := f.String("trimmed", "0,50,90", "percent of each partition that is trimmed to try")
	runs := f.String("runs", "1,2,4", "collections at once to try")
	if err := f.Parse(args); err != nil {
		return err
	}
	rates, err1 := numbers(*orphans)
	trims, err2 := numbers(*trimmed)
	widths, err3 := numbers(*runs)
	if err := errors.Join(err1, err2, err3); err != nil {
		return err
	}
	fmt.Printf("%d groups, %d appends each, %d byte records, %s/%s, %d cores, %s\n\n", b.spec.Groups, b.spec.Commits, b.spec.Value, runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
	fmt.Println("| Orphans per 100 appends | Trimmed | Segments | Deleted | MiB freed | Seconds | LIST | GET | DELETE | S3 $ per 1M deleted |")
	fmt.Println("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	var last map[string][]byte
	for _, t := range trims {
		b.spec.Trimmed = t
		log, err := b.spec.Fill(ctx)
		if err != nil {
			return err
		}
		for _, rate := range rates {
			last = maps.Clone(log)
			if err := orphan(last, b.spec, rate); err != nil {
				return err
			}
			r, err := b.median(ctx, last, 1, segments)
			if err != nil {
				return err
			}
			fmt.Printf("| %d | %d%% | %d | %d | %.1f | %.2f | %s | %s |\n", rate, t, r.all, r.gone, float64(r.bytes)/(1<<20), r.took.Seconds(), r.requests(), r.per(r.gone))
		}
	}
	fmt.Println("\n| What | Runs at once | Deleted | Seconds | LIST | GET | DELETE | S3 $ |")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|---:|")
	for _, what := range []struct {
		name string
		do   collection
	}{{"segments", segments}, {"old records", records}} {
		for _, n := range widths {
			r, err := b.median(ctx, last, n, what.do)
			if err != nil {
				return err
			}
			fmt.Printf("| %s | %d | %d | %.2f | %s | %.4f |\n", what.name, n, r.gone, r.took.Seconds(), r.requests(), r.cost())
		}
	}
	return nil
}

func numbers(list string) ([]int, error) {
	var out []int
	for s := range strings.SplitSeq(list, ",") {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("%q is not a list of numbers", list)
		}
		out = append(out, n)
	}
	return out, nil
}

// orphan adds segments whose append lost its slot to another one.
func orphan(objects map[string][]byte, s bucket.Spec, rate int) error {
	value := []byte(strings.Repeat("v", s.Value))
	ms := time.Now().UnixMilli()
	for i := range s.Groups * s.Commits * rate / 100 {
		g := uint32(i % s.Groups)
		h := format.SegmentHeader{WriterEpoch: 1, CreatedMs: ms, WriterAgent: "bench-2", Intents: []format.Intent{{CG: fmt.Sprintf("orders.g%d", g), Gen: uint64(2 + i/s.Groups)}}}
		body, _, err := format.EncodeSegment(h, []format.Block{{Topic: "orders", Partition: g, Producer: format.UUID{0x01, 0x96, 15: byte(g + 1)}, Records: []format.Record{{Value: value}, {Value: value}}}})
		if err != nil {
			return err
		}
		objects[format.SegmentKey(ms, "bench-2", 1, format.NewULID(uint64(ms), [10]byte{6: byte(i >> 24), 7: byte(i >> 16), 8: byte(i >> 8), 9: byte(i)}))] = body
	}
	return nil
}

type result struct {
	all, gone uint64
	bytes     int64
	reqs      gc.Requests
	took      time.Duration
}

func (r result) requests() string {
	return fmt.Sprintf("%d | %d | %d", r.reqs.List, r.reqs.Get, r.reqs.Delete)
}

// cost is what S3 charges for the requests: deletes are free.
func (r result) cost() float64 { return float64(r.reqs.List)*5e-6 + float64(r.reqs.Get)*0.4e-6 }

func (r result) per(n uint64) string {
	if n == 0 {
		return ""
	}
	return fmt.Sprintf("%.2f", r.cost()*1e6/float64(n))
}

type collection func(context.Context, store.Store, format.Stride) (result, error)

func segments(ctx context.Context, s store.Store, stride format.Stride) (result, error) {
	r, err := collect.Segments(ctx, s, collect.Options{Cluster: bucket.Cluster, Stride: stride})
	if err == nil && (r.Code != core.OK || r.Failed+r.Open.Segments+r.Unreadable.Segments > 0) {
		err = fmt.Errorf("collection: %+v", r)
	}
	return result{reqs: r.Requests}, err
}

func records(ctx context.Context, s store.Store, stride format.Stride) (result, error) {
	r, err := collect.Logs(ctx, s, collect.Options{Cluster: bucket.Cluster, Stride: stride})
	if err == nil && (r.Code != core.OK || r.Failed > 0) {
		err = fmt.Errorf("pruning: %+v", r)
	}
	return result{reqs: r.Requests}, err
}

func (b bench) median(ctx context.Context, objects map[string][]byte, n int, do collection) (result, error) {
	var all []result
	for range b.rounds {
		r, err := b.once(ctx, objects, n, do)
		if err != nil {
			return result{}, err
		}
		all = append(all, r)
	}
	slices.SortFunc(all, func(a, b result) int { return cmp.Compare(a.took, b.took) })
	return all[len(all)/2], nil
}

// once uploads the objects, has n collections go over them together, audits
// what is left and counts it.
func (b bench) once(ctx context.Context, objects map[string][]byte, n int, do collection) (out result, err error) {
	c, err := bucket.Local(b.endpoint)
	if err != nil {
		return result{}, err
	}
	s, err := bucket.Upload(ctx, c, objects)
	if s != nil {
		defer func() { err = errors.Join(err, bucket.Remove(ctx, s)) }()
	}
	if err != nil {
		return result{}, err
	}
	parts, errs := make([]result, n), make([]error, n)
	var wg sync.WaitGroup
	start := time.Now()
	for i := range n {
		wg.Go(func() { parts[i], errs[i] = do(ctx, s, b.spec.Stride) })
	}
	wg.Wait()
	out.took = time.Since(start)
	if err := errors.Join(errs...); err != nil {
		return out, err
	}
	for _, p := range parts {
		out.reqs.List, out.reqs.Get, out.reqs.Delete = out.reqs.List+p.reqs.List, out.reqs.Get+p.reqs.Get, out.reqs.Delete+p.reqs.Delete
	}
	rep, err := audit.Local(ctx, b.verifier, c, "--deep")
	if err != nil {
		return out, err
	}
	if bad := rep.Bad(); len(bad) > 0 || !rep.Complete {
		return out, fmt.Errorf("the bucket is not clean: %v %s", bad, rep.Reason)
	}
	left, err := bucket.List(ctx, s)
	if err != nil {
		return out, err
	}
	for key, body := range objects {
		if strings.HasPrefix(key, "seg/") {
			out.all++
		}
		if !left[key] {
			out.gone++
			out.bytes += int64(len(body))
		}
	}
	return out, nil
}
