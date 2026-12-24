package bench

import (
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/bench/cost"
	"github.com/jackeddisciple/pipberry/internal/config"
)

const plan = `id: B-01
title: Append latency
about: |
  How long it takes.
measure: 20s
base: {partitions: 8, cg_size: 4, rate: 400, bytes: 1KiB, write.group_buffer: 32MiB}
vary:
  write.max_batch_delay: [50ms, 250ms]
  bytes: [100, 10KiB]
`

func TestAPlanIsEveryCombination(t *testing.T) {
	p, err := ParsePlan([]byte(plan))
	if err != nil {
		t.Fatal(err)
	}
	if p.ID != "B-01" || p.About != "How long it takes." || p.Runs != 3 || p.Warmup != 10*time.Second || p.Measure != 20*time.Second {
		t.Fatalf("%+v", p)
	}
	var names []string
	for _, at := range p.Points {
		names = append(names, at.Name)
	}
	if want := []string{"max_batch_delay=50ms bytes=100", "max_batch_delay=50ms bytes=10KiB", "max_batch_delay=250ms bytes=100", "max_batch_delay=250ms bytes=10KiB"}; !slices.Equal(names, want) {
		t.Fatalf("%q", names)
	}
	last := p.Points[3]
	if last.Partitions != 8 || last.Bytes != 10<<10 || last.Records != 1 || last.Groups() != 2 || p.Points[0].Set["write.max_batch_delay"] != "50ms" {
		t.Fatalf("%+v", p.Points)
	}
	cfg, err := config.Load("", last.Overrides())
	if err != nil || cfg.Write.MaxBatchDelay.D() != 250*time.Millisecond || cfg.Write.GroupBuffer != 32<<20 {
		t.Fatalf("%+v %v", cfg.Write, err)
	}
	l, err := last.Load(cfg)
	if err != nil || l.Groups != 2 || l.Flush != 250*time.Millisecond || l.BytesPerSecond != 400*10240 || l.Layout != cost.Separate {
		t.Fatalf("%+v %v", l, err)
	}
}

// Whether the records of a flush go inline follows from how many there are.
func TestSmallFlushesGoInline(t *testing.T) {
	at := Point{Agents: 1, Partitions: 4, CGSize: 1, Rate: 40, Records: 1, Bytes: 1 << 10}
	for _, tc := range []struct {
		threshold string
		delay     time.Duration
		want      cost.Layout
	}{
		{"0", 100 * time.Millisecond, cost.Separate},
		{"64KiB", 100 * time.Millisecond, cost.Inline},
		{"64KiB", 10 * time.Second, cost.Separate},
	} {
		cfg, err := config.Load("", []string{"PIPBERRY_WRITE_INLINE_THRESHOLD=" + tc.threshold, "PIPBERRY_WRITE_MAX_BATCH_DELAY=" + tc.delay.String()})
		if err != nil {
			t.Fatal(err)
		}
		if l, err := at.Load(cfg); err != nil || l.Layout != tc.want {
			t.Errorf("up to %s inline and a flush every %v: %+v %v", tc.threshold, tc.delay, l, err)
		}
	}
}

func TestTheLayoutFollowsTheConfig(t *testing.T) {
	at := Point{Agents: 1, Partitions: 8, CGSize: 1, Rate: 40, Records: 1, Bytes: 1 << 10}
	load := func(env ...string) cost.Load {
		cfg, err := config.Load("", append(env, "PIPBERRY_WRITE_MAX_BATCH_DELAY=200ms"))
		if err != nil {
			t.Fatal(err)
		}
		l, err := at.Load(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	apart, shared := load(), load("PIPBERRY_WRITE_SHARED_SEGMENTS=true")
	if apart.Layout != cost.Separate || shared.Layout != cost.Shared || shared.Segments() > apart.Segments()/3 {
		t.Errorf("%v segments a second apart, %v shared", apart.Segments(), shared.Segments())
	}
	// Small flushes have no segment to share, and go on the same ticks.
	small := load("PIPBERRY_WRITE_SHARED_SEGMENTS=true", "PIPBERRY_WRITE_INLINE_THRESHOLD=64KiB")
	if small.Layout != cost.Inline || small.Commits() != shared.Commits() || small.Segments() != 0 {
		t.Errorf("%v commits a second inline, %v shared, layout %s", small.Commits(), shared.Commits(), small.Layout)
	}
}

func TestARateByItsData(t *testing.T) {
	p, err := ParsePlan([]byte("id: x\ntitle: y\nbase: {mib_per_second: 50, records: 64, bytes: 1KiB}\n"))
	if err != nil || len(p.Points) != 1 || p.Points[0].Rate != 800 || p.Points[0].Data() != 50<<20 {
		t.Fatalf("%+v %v", p, err)
	}
}

func TestWhatIsNoPlan(t *testing.T) {
	const head = "id: x\ntitle: y\n"
	for in, want := range map[string]string{
		"title: y\n":                                       "needs an id",
		"id: a/b\ntitle: y\n":                              "needs an id",
		head + "speed: 1\n":                                "speed",
		head + "runs: 0\n":                                 "at least one run",
		head + "measure: 0s\n":                             "time to measure",
		head + "base: {partition: 3}\n":                    "partition",
		head + "base: {write.max_batch: 3}\n":              "no setting is called write.max_batch",
		head + "base: {write.max_batch_delay: soon}\n":     "max_batch_delay",
		head + "base: {write.max_batch_delay: [1s, 2s]}\n": "plain value",
		head + "base: {agents: 0}\n":                       "at least 1",
		head + "base: {rate: 0}\n":                         "above 0",
		head + "base: {records: 1000, bytes: 1MiB}\n":      "too large",
		head + "vary: {rate: 5}\n":                         "needs a list",
		head + "vary: {rate: []}\n":                        "needs a list",
		head + "---\nid: z\n":                              "one YAML document",
	} {
		if _, err := ParsePlan([]byte(in)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want %q", in, err, want)
		}
	}
}

func TestBigBatchesFlushEarly(t *testing.T) {
	l := cost.Load{Agents: 1, Groups: 2, Flush: time.Second, Layout: cost.Separate, BytesPerSecond: 64 << 20, BatchBytes: 4 << 20}
	if got := l.Commits(); math.Abs(got-16) > 1e-9 {
		t.Fatalf("%v commits a second, want 8 for each group", got)
	}
	l.BatchBytes = 1 << 30
	if got := l.Commits(); got != 2 {
		t.Fatalf("%v commits a second, want a flush a second", got)
	}
}

func TestThinTrafficFlushesByTheAppend(t *testing.T) {
	l := cost.Load{Agents: 1, Groups: 10, Flush: 250 * time.Millisecond, Layout: cost.Separate}
	for appends, want := range map[float64]float64{0: 4, 10_000: 1 / 0.251, 10: 0.8, 0.1: 1 / 100.25} {
		l.Appends = appends
		if got := l.Commits() / 10; math.Abs(got-want) > 1e-9 {
			t.Errorf("%v appends a second make %v flushes for each group, want %v", appends, got, want)
		}
	}
}
