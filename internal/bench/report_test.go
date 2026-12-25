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
	r, err := Start(p, Environment{Engine: "pipberry v1", Cores: 8, Machine: "M", Store: "minio", RoundTrip: config.Duration(1500 * time.Microsecond)}, nil, func(at *Point) (cost.Load, error) { return at.Load(config.Defaults()) })
	if err != nil {
		t.Fatal(err)
	}
	r.Started = time.Date(2026, 12, 24, 1, 2, 3, 0, time.UTC)
	r.Points[0].Model = cost.Rates{Put: 40}
	for _, slower := range []time.Duration{0, 20, 10} {
		run := &Run{Seconds: 10, Tally: Tally{Due: 10240, Acked: 10240, Done: 10240}, Sent: map[string]float64{"put commit": 200, "put segment": 200 + float64(slower), "delete segment": 99}, CPUSeconds: 5}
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
	rep, err := NewReport(back, prices, "How.", "charts")
	if err != nil {
		t.Fatal(err)
	}
	got := rep.Text
	const want = `# Benchmarks

How.

## B-07 Things

They matter.

2026-12-24, pipberry v1 on minio. Load on M, 8 cores, round trip 1.50 ms. 3 runs of 15s a point after 5s of warmup, the median and the range. A run is at most 9.1% off the median p50. Stopped early: 1 of 2 points did not get all runs.

| max_batch_delay | MiB/s | p99                 | commits/s per group | requests/s          | counted against model | PUT per GiB            | $ per GiB on s3              |
| --------------- | ----- | ------------------- | ------------------- | ------------------- | --------------------- | ---------------------- | ---------------------------- |
| 100ms | 1.00  | 110 ms (100 to 120) | 10.0                | 41.0 (40.0 to 42.0) | 2.5% (0.0% to 5.0%)   | 41,984 (40,960 to 43,008) | $0.210 ($0.205 to $0.215) |
`
	// The last column is as wide as its widest cell, whatever that is.
	if squeeze(got) != squeeze(want) {
		t.Fatalf("%s\nwant\n%s", got, want)
	}
}

func TestColumnsOfReadsAndFaults(t *testing.T) {
	r := Result{Axes: []string{"what"}, Points: []PointResult{
		{Point: Point{Do: Fetch, Values: []string{"fetch"}}, Runs: []*Run{{Seconds: 2, Delivered: 4 << 20, Hits: 3, Misses: 1, Tally: Tally{Due: 10, Acked: 10}, Sent: map[string]float64{"get segment": 20}, Bytes: map[string]float64{"get segment": 6 << 20, "get commit": 2 << 20, "put segment": 9}}}},
		{Point: Point{Do: Append, Values: []string{"append"}}, Runs: []*Run{{Seconds: 1, Crashes: 2, Gaps: &Histogram{}, Tally: Tally{Due: 4, Acked: 3}, Sent: map[string]float64{"put commit": 200, "get commit": 3}, Unclear: map[string]float64{"put commit": 2}}}},
	}}
	r.Points[1].Runs[0].Gaps.Record(3 * time.Second)
	r.Points[1].Runs[0].Gaps.Record(5 * time.Second)
	r.Show = []string{"mib", "hits", "read", "each", "acked", "lost", "settled", "crashes", "gap", "longest", "p50", "off", "model"}
	got, err := r.Table(nil)
	if err != nil {
		t.Fatal(err)
	}
	const want = `| what | MiB/s | cache hits | bytes read per byte asked for | GETs each | committed | commits without an answer | commits read back | crashes | no commits for | at most for | p50 | counted against model | model |
| - | - | - | - | - | - | - | - | - | - | - | - | - | - |
| fetch | 2.00 | 75.00% | 2.00 | 2.00 | 100.00% | - | - | 0 | - | - | - | - | - |
| append | 0 | - | - | 1.00 | 75.00% | 1.00% | 1.50% | 2.00 | 3015 ms | 5000 ms | - | - | - |
`
	if squeeze(got) != want {
		t.Fatalf("%s\nwant\n%s", squeeze(got), want)
	}
}

// Runs that only read have no latency, and one run has nothing to differ from.
func TestHowFarRunsAreApart(t *testing.T) {
	read := func(mib ...int64) PointResult {
		p := PointResult{Point: Point{Do: Read}}
		for _, n := range mib {
			p.Runs = append(p.Runs, &Run{Seconds: 1, Delivered: n << 20})
		}
		return p
	}
	for want, points := range map[string][]PointResult{
		"A run is at most 25.0% off the median MiB/s.": {read(100, 98, 101), read(8, 10, 8)},
		"A run is at most 0.0% off the median MiB/s.":  {read(5, 5)},
		"after 0s of warmup.":                          {read(5)},
	} {
		if got := (&Result{Points: points}).Conditions(); !strings.HasSuffix(got, want) {
			t.Errorf("%s\nwant ... %s", got, want)
		}
	}
}

func squeeze(s string) string {
	for strings.Contains(s, "  ") || strings.Contains(s, "--") {
		s = strings.NewReplacer("  ", " ", "--", "-").Replace(s)
	}
	return s
}

func TestFigures(t *testing.T) {
	for v, want := range map[float64]string{0: "0", 0.0123456: "0.0123", 0.5: "0.500", 1.234: "1.23", 12.34: "12.3", 123.4: "123", 9999: "9999", 98765.4: "98,765", -123456: "-123,456", 1234567: "1,234,567", -3.21: "-3.21"} {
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
