package bench

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/bench/cost"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func result(t *testing.T) *Result {
	p, err := ParsePlan([]byte("id: B-07\ntitle: Things\nabout: They matter.\nshow: [mib, p99, commits, counted, off, puts, cost]\nbase: {partitions: 4, cg_size: 2, rate: 1024, bytes: 1KiB}\nvary: {write.max_batch_delay: [100ms, 1s]}\n"))
	if err != nil {
		t.Fatal(err)
	}
	r, err := Start(p, Environment{Engine: "v1", Cores: 8, Machine: "M", Store: "minio", RoundTrip: config.Duration(1500 * time.Microsecond)}, config.Defaults(), func(at *Point) (cost.Load, error) { return at.Load(config.Defaults()) })
	if err != nil {
		t.Fatal(err)
	}
	r.Started = time.Date(2026, 12, 24, 1, 2, 3, 0, time.UTC)
	r.Points[0].Model = cost.Rates{Put: 40}
	for _, slower := range []time.Duration{0, 20, 10} {
		run := &Run{Seconds: 10, Tally: Tally{Due: 10240, Acked: 10240}, Sent: map[string]float64{"put commit": 200, "put segment": 200 + float64(slower), "delete segment": 99}, CPUSeconds: 5}
		run.Latency.Record((100 + slower) * time.Millisecond)
		r.Points[0].Runs = append(r.Points[0].Runs, run)
	}
	return r
}

func TestAReportHasMediansAndRanges(t *testing.T) {
	r := result(t)
	path := filepath.Join(t.TempDir(), "deep", "b07.json")
	if err := r.Write(path); err != nil {
		t.Fatal(err)
	}
	back, err := ReadResults(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	prices := []*store.Profile{{Provider: "free"}, {Provider: "s3", Prices: &store.Prices{ClassAPerMillionUSD: 5}}}
	got, err := Report(back, prices, "How.")
	if err != nil {
		t.Fatal(err)
	}
	const want = `# Benchmarks

How.

## B-07 Things

They matter.

2026-12-24 on minio. Agents and load on M, 8 cores, round trip 1.50 ms. Pipberry v1, 3 runs of 30s a point after 10s of warmup, the median and the range.

| point                 | MiB/s | p99                 | commits/s per group | requests/s          | counted against model | PUT per GiB            | $ per GiB on s3              |
| --------------------- | ----- | ------------------- | ------------------- | ------------------- | --------------------- | ---------------------- | ---------------------------- |
| max_batch_delay=100ms | 1.00  | 110 ms (100 to 120) | 10.0                | 41.0 (40.0 to 42.0) | 2.5% (0.0% to 5.0%)   | 41984 (40960 to 43008) | $0.210 ($0.205 to $0.215) |
`
	// The last column is as wide as its widest cell, whatever that is.
	if squeeze(got) != squeeze(want) {
		t.Fatalf("%s\nwant\n%s", got, want)
	}
}

func squeeze(s string) string {
	for strings.Contains(s, "  ") || strings.Contains(s, "--") {
		s = strings.NewReplacer("  ", " ", "--", "-").Replace(s)
	}
	return s
}

func TestFigures(t *testing.T) {
	for v, want := range map[float64]string{0: "0", 0.0123456: "0.0123", 0.5: "0.500", 1.234: "1.23", 12.34: "12.3", 123.4: "123", 98765.4: "98765", -3.21: "-3.21"} {
		if got := figure(v); got != want {
			t.Errorf("%v is written %s, want %s", v, got, want)
		}
	}
}

func TestWhatIsNoResult(t *testing.T) {
	dir := t.TempDir()
	if _, err := ReadResults(dir); err == nil {
		t.Error("an empty directory has results")
	}
	for body, want := range map[string]string{`{"schema": 2}`: "schema 2", `{`: "unexpected end", `{"schema": 1, "points": [{"runs": [{"latency": {"buckets_us": "x"}}]}]}`: "no bucket"} {
		path := filepath.Join(dir, "r.json")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadResults(path); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", body, err, want)
		}
	}
}

// What an agent said before it gave up is all there is to go by.
func TestAnAgentThatDoesNotStart(t *testing.T) {
	sh := filepath.Join(t.TempDir(), "agent")
	if err := os.WriteFile(sh, []byte("#!/bin/sh\necho no bucket today >&2\nexit 3\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	a := Agents{Program: sh}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	err := a.Start(ctx, config.Defaults(), 2)
	if err == nil || !strings.Contains(err.Error(), "bench-1 did not start") || !strings.Contains(err.Error(), "no bucket today") {
		t.Fatal(err)
	}
	if _, err := os.Stat(a.dir); !os.IsNotExist(err) {
		t.Fatalf("its files are still there: %v", err)
	}
}
