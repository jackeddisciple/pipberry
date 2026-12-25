package bench

import (
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/bench/cost"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const plan = `id: B-01
title: Append latency
about: |
  How long it takes.
pause: 1s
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
	if p.ID != "B-01" || p.About != "How long it takes." || p.Runs != 3 || p.Pause != time.Second || p.Warmup != 5*time.Second || p.Measure != 20*time.Second {
		t.Fatalf("%+v", p)
	}
	var names []string
	for _, at := range p.Points {
		names = append(names, at.Name)
	}
	if want := []string{"max_batch_delay=50ms, bytes=100", "max_batch_delay=50ms, bytes=10KiB", "max_batch_delay=250ms, bytes=100", "max_batch_delay=250ms, bytes=10KiB"}; !slices.Equal(names, want) {
		t.Fatalf("%q", names)
	}
	last := p.Points[3]
	if !slices.Equal(p.Axes, []string{"max_batch_delay", "bytes"}) || !slices.Equal(last.Values, []string{"250ms", "10KiB"}) || !slices.Equal(p.Points[0].Values, []string{"50ms", "100"}) {
		t.Fatalf("%q: %q", p.Axes, last.Values)
	}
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

func TestThePlansInTheRepositoryWork(t *testing.T) {
	files, err := filepath.Glob("../../bench/plans/*.yaml")
	if err != nil || len(files) < 10 {
		t.Fatalf("%d plans, %v", len(files), err)
	}
	for _, f := range files {
		p, err := ReadPlan(f, Cut{})
		if err != nil {
			t.Error(err)
			continue
		}
		if p.About == "" || !strings.HasPrefix(p.ID, "B-") {
			t.Errorf("%s: %s says nothing about itself", f, p.ID)
		}
		var names []string
		for i := range p.Points {
			names = append(names, p.Points[i].Name)
		}
		if n := len(names); n == 0 || len(slices.Compact(slices.Sorted(slices.Values(names)))) != n {
			t.Errorf("%s: points %q", f, names)
		}
	}
}

// An axis can have names for settings that belong together.
func TestAnAxisWithNames(t *testing.T) {
	p, err := ParsePlan([]byte(`id: x
title: y
base: {do: fetch, fill: 1MiB, read.cache: 1MiB}
vary:
  what:
    all of it: {}
    the end, fresh: {at_end: true, fresh: true, read.cache: 0}
  rate: [10, 20]
`))
	if err != nil {
		t.Fatal(err)
	}
	last := p.Points[3]
	if len(p.Points) != 4 || p.Points[0].Name != "all of it, rate=10" || p.Points[0].AtEnd || p.Points[0].Set["read.cache"] != "1MiB" {
		t.Fatalf("%+v", p.Points)
	}
	if last.Name != "the end, fresh, rate=20" || !slices.Equal(last.Values, []string{"the end, fresh", "20"}) || !last.AtEnd || !last.Fresh || last.Set["read.cache"] != "0" || last.Rate != 20 {
		t.Fatalf("%+v", last)
	}
}

func TestWhatRunsOnALocalStoreOnly(t *testing.T) {
	for in, local := range map[string]bool{
		"{}":                                            false,
		"{do: fetch, fill: 1MiB}":                       false,
		"{do: read, fill: 1MiB}":                        false,
		"{do: recover, commits: 5}":                     true,
		"{crash_every: 10s, back_after: 1s}":            true,
		"{lose_replies: 0.01}":                          true,
		"{lose_replies: 0, liveness.lease_timeout: 5s}": false,
		"{consumers: 1}":                                false,
	} {
		p, err := ParsePlan([]byte("id: x\ntitle: y\nbase: " + in + "\n"))
		if err != nil {
			t.Errorf("%s: %v", in, err)
			continue
		}
		if got := p.Points[0].OnlyLocal(); (got != "") != local {
			t.Errorf("%s: %q", in, got)
		}
	}
}

// What a run is going to send has to be known before it starts, the log it
// reads from included.
func TestNeedsCountTheFill(t *testing.T) {
	need := func(in string) store.Usage {
		p, err := ParsePlan([]byte("id: x\ntitle: y\nwarmup: 5s\nmeasure: 10s\nbase: " + in + "\n"))
		if err != nil {
			t.Fatal(err)
		}
		l, err := p.Points[0].Load(config.Defaults())
		if err != nil {
			t.Fatal(err)
		}
		return p.Needs(&p.Points[0], l)
	}
	idle := need("{do: read, fill: 64KiB, records: 64}")
	full := need("{do: read, fill: 64MiB, records: 64}")
	if got := full.Put - idle.Put; got != 2*1023 {
		t.Errorf("%d PUTs more to write 1023 appends more", got)
	}
	if got := full.Get - idle.Get; got != 1023 {
		t.Errorf("%d GETs more to read them", got)
	}
	// Up to three blocks for a fetch of two that starts within one.
	fetch := need("{do: fetch, fill: 64KiB, records: 64, rate: 100, fetch_bytes: 128KiB}")
	if got := fetch.Get - idle.Get; got < 9000-5 || got > 9000+5 {
		t.Errorf("%d GETs more for 3000 fetches", got)
	}
	// Only a log that is being read has its head looked at, every 100 ms.
	one, all := need("{do: read, partitions: 16, fill: 64KiB, readers: 1}"), need("{do: read, partitions: 16, fill: 64KiB, readers: 16}")
	if got := all.Get - one.Get; got != 15*10*30 {
		t.Errorf("%d GETs more for 15 readers more", got)
	}
}

// Whether the records of a flush go inline follows from how many there are.
func TestSmallFlushesGoInline(t *testing.T) {
	at := Point{Do: Append, Agents: 1, Partitions: 4, CGSize: 1, Rate: 40, Records: 1, Bytes: 1 << 10}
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
	at := Point{Do: Append, Agents: 1, Partitions: 8, CGSize: 1, Rate: 40, Records: 1, Bytes: 1 << 10}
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

// What consumers read is part of what an append costs. However many there are
// of a partition, the agent they ask gets it once.
func TestConsumersReadWhatIsAppended(t *testing.T) {
	at := Point{Do: Append, Agents: 1, Partitions: 16, CGSize: 4, Rate: 1600, Records: 1, Bytes: 100, FetchBytes: 1 << 20}
	load := func(consumers int) cost.Load {
		at.Consumers = consumers
		l, err := at.Load(config.Defaults())
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	none, one, three := load(0), load(1), load(3)
	if none.Readers != 0 || none.Rates().Get != 0 {
		t.Errorf("nobody reads: %+v", none.Rates())
	}
	// 40 looks at the head, and 15.8 commits with four partitions each.
	if got := one.Rates().Get; math.Abs(got-(40+5*one.Commits())) > 0.5 {
		t.Errorf("%v GETs a second for %v commits", got, one.Commits())
	}
	if three.Rates() != one.Rates() {
		t.Errorf("three consumers: %+v, one: %+v", three.Rates(), one.Rates())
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
		"title: y\n":                                         "needs an id",
		"id: a/b\ntitle: y\n":                                "needs an id",
		head + "speed: 1\n":                                  "speed",
		head + "runs: 0\n":                                   "at least one run",
		head + "measure: 0s\n":                               "time to measure",
		head + "pause: -1s\n":                                "time to measure",
		head + "base: {partition: 3}\n":                      "partition",
		head + "base: {write.max_batch: 3}\n":                "no setting is called write.max_batch",
		head + "base: {write.max_batch_delay: soon}\n":       "max_batch_delay",
		head + "base: {write.max_batch_delay: [1s, 2s]}\n":   "plain value",
		head + "base: {agents: 0}\n":                         "at least 1",
		head + "base: {rate: 0}\n":                           "above 0",
		head + "base: {records: 1000, bytes: 1MiB}\n":        "too large",
		head + "base: {records: 4096}\n":                     "larger than write.max_batch_bytes, 4MiB",
		head + "vary: {rate: 5}\n":                           "needs a list",
		head + "vary: {rate: {}}\n":                          "needs a list",
		head + "vary: {what: {fast: {speed: 1}}}\n":          "speed",
		head + "base: {do: sleep}\n":                         "do is append",
		head + "base: {do: fetch}\n":                         "log to fill",
		head + "base: {do: read, fill: 1MiB, readers: 2}\n":  "partition each",
		head + "base: {do: recover}\n":                       "log of commits",
		head + "base: {crash_every: 1s, back_after: 2s}\n":   "longer than back_after",
		head + "base: {lose_replies: 1}\n":                   "a share",
		head + "base: {fetch_bytes: 0}\n":                    "above it",
		head + "base: {consumers: -1}\n":                     "consumers follow appends",
		head + "base: {do: fetch, fill: 1MiB, consumers: 1}": "consumers follow appends",
		head + "vary: {rate: []}\n":                          "needs a list",
		head + "---\nid: z\n":                                "one YAML document",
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
