// Command simreal runs a scenario on the simulator and on a local S3
// endpoint, and says how far apart the two are. It refuses endpoints that
// could send a bill.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/simreal"
	"github.com/jackeddisciple/pipberry/profiles"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "simreal:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("simreal", flag.ContinueOnError)
	endpoint := f.String("endpoint", "http://127.0.0.1:19000", "a local S3 endpoint")
	bucket := f.String("bucket", "pipberry-lab", "a bucket for scratch data")
	latency := f.String("latency", "minio", "the measured latency to give the simulator")
	scenarios := f.String("scenarios", "SC-01,SC-09", "scenarios to run")
	seeds := f.Int("seeds", 4, "seeds of each")
	stretch := f.Int("stretch", 40, "how many times more each producer sends")
	doc := f.String("doc", "", "write the report to this file")
	if err := f.Parse(args); err != nil {
		return err
	}
	raw, err := profiles.Calibration(*latency)
	if err != nil {
		return err
	}
	cal, err := sim.ParseCalibration(raw)
	if err != nil {
		return err
	}
	scratch, err := simreal.NewBucket(ctx, *endpoint, *bucket)
	if err != nil {
		return err
	}
	defer func() {
		if err := scratch.Clean(); err != nil {
			fmt.Fprintln(os.Stderr, "simreal:", err)
		}
	}()
	var rows []simreal.Row
	for id := range strings.SplitSeq(*scenarios, ",") {
		sc, ok := sim.Lookup(id)
		if !ok {
			return fmt.Errorf("no scenario %q", id)
		}
		row, err := simreal.Compare(ctx, sc, cal, *seeds, *stretch, scratch.Open)
		if err != nil {
			return fmt.Errorf("%s: %w", id, err)
		}
		rows = append(rows, row)
	}
	var b bytes.Buffer
	simreal.Write(&b, cal, fmt.Sprintf("%s/%s with %d cores, %s", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), time.Now().UTC().Format(time.DateOnly)), *seeds, *stretch, rows)
	fmt.Print(b.String())
	if *doc != "" {
		if err := os.WriteFile(*doc, b.Bytes(), 0o644); err != nil {
			return err
		}
	}
	for _, r := range rows {
		if !r.Close() {
			err = errors.Join(err, fmt.Errorf("%s: the simulator is off by more than %.1f times", r.ID, simreal.Slack))
		}
	}
	return err
}
