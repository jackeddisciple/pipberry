package server

import (
	"context"
	"flag"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/collect"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/metrics"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/profiles"
)

var update = flag.Bool("update", false, "rewrite golden files")

type share float64

func (s share) Used(store.Class) (float64, bool) { return float64(s), true }

// example is a scrape of an agent that has seen a bit of everything.
func example(t testing.TB) []metrics.Source {
	t.Helper()
	const self = "agent-a"
	m := newTelemetry(self)
	holds := func(cg string, epoch, head uint64) {
		m.told(ownership.Holding{CG: cg, Owner: "agent-a", Epoch: epoch, Serving: true})
		m.told(writer.Standing{CG: cg, Phase: "serving", Epoch: epoch, Head: head})
	}
	holds("orders.g0", 1, 41)
	holds("orders.g1", 3, 97)
	m.told(writer.Attempt{CG: "orders.g1", Kind: format.KindEpochChange, Gen: 90, Epoch: 3, Reason: format.ReasonTakeover, Outcome: writer.Committed})
	holds("orders.g2", 2, 12)
	m.told(ownership.Holding{CG: "orders.g2", Owner: "agent-b", Epoch: 3})
	m.told(writer.Standing{CG: "orders.g2", Phase: "fenced", Epoch: 3, Head: 13})
	for i, o := range writer.Outcomes() {
		for range 6 - i {
			m.told(writer.Attempt{CG: "orders.g0", Kind: format.KindAppend, Outcome: o})
		}
	}
	at := writer.Attempt{ID: "a", Segment: "seg/x", Sealed: 250 * time.Millisecond, Stored: 262 * time.Millisecond, Decided: 271 * time.Millisecond, Outcome: writer.Committed}
	m.appended(writer.Result{Code: core.Committed, Accepted: 130 * time.Millisecond, Attempt: &at}, nil, 142*time.Millisecond)
	lost := writer.Attempt{ID: "b", Sealed: 250 * time.Millisecond, Stored: 250 * time.Millisecond, ReadBack: 2250 * time.Millisecond, Decided: 2258 * time.Millisecond, Outcome: writer.ReadBackOurs}
	m.appended(writer.Result{Code: core.Committed, Attempt: &lost}, nil, 2259*time.Millisecond)
	m.appended(writer.Result{Code: core.Unavailable}, nil, time.Minute)
	m.appended(writer.Result{}, context.Canceled, time.Second)
	m.fetched(reader.Cached, reader.Result{Code: core.OK, Records: make([]reader.Record, 1), Waited: time.Second}, 1003*time.Millisecond)
	m.fetched(reader.Fresh, reader.Result{Code: core.OK, Records: make([]reader.Record, 1)}, 9*time.Millisecond)
	m.alerts[core.AlertUncertain].Add(1)

	times := NewStoreTimes()
	tally := &store.Tally{See: times.Observe}
	saw := func(op store.Op, k store.Kind, o store.Outcome, took time.Duration) {
		tally.Saw(store.Exchange{Op: op, Kind: k, Outcome: o, Took: took})
	}
	saw(store.OpPut, store.KindSegment, store.OK, 12*time.Millisecond)
	saw(store.OpPut, store.KindCommit, store.OK, 9*time.Millisecond)
	saw(store.OpPut, store.KindCommit, store.Ambiguous, 2*time.Second)
	saw(store.OpGet, store.KindCommit, store.OK, 8*time.Millisecond)
	tally.AddBytes(store.OpPut, store.KindSegment, 4096)
	aws, err := profiles.Load("aws-s3")
	if err != nil {
		t.Fatal(err)
	}
	return []metrics.Source{
		func(w *metrics.Writer) { about(w, self, "c1", "0.0.0") }, m.write,
		func(w *metrics.Writer) {
			writeBuffers(w, 4096, map[string]int64{"orders.g0": 4096, "orders.g1": 0}, 64<<20, 512<<20)
			writeMembers(w, clusterCount{live: 2, dead: 1, owned: 3, free: 1})
		},
		Requests(tally, aws), times.Metrics, BudgetUse("aws-s3", share(0.25), share(0.5)),
		CacheUse(NewBlockCache(256 << 20)),
	}
}

func goldenMetrics(t testing.TB) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "metrics.golden"))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// Dashboards and alerts are written against these names and labels.
func TestMetricsGolden(t *testing.T) {
	rec := httptest.NewRecorder()
	metrics.Handler(example(t)...).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	got := rec.Body.String()
	if *update {
		if err := os.WriteFile(filepath.Join("testdata", "metrics.golden"), []byte(got), 0o644); err != nil { //nolint:gosec // it is checked in
			t.Fatal(err)
		}
	}
	if want := goldenMetrics(t); got != want {
		g, w := strings.Split(got, "\n"), strings.Split(want, "\n")
		for i := range max(len(g), len(w)) {
			if i >= len(g) || i >= len(w) || g[i] != w[i] {
				t.Fatalf("line %d differs, make golden if that is meant:\n got %q\nwant %q", i+1, slices.Concat(g, []string{""})[min(i, len(g))], slices.Concat(w, []string{""})[min(i, len(w))])
			}
		}
	}
}

var metricType = regexp.MustCompile(`(?m)^# TYPE (\S+) (\S+)$`)

func metricTypes(text string) map[string]string {
	out := map[string]string{}
	for _, m := range metricType.FindAllStringSubmatch(text, -1) {
		out[m[1]] = m[2]
	}
	return out
}

// An agent serves what the golden file shows, and no name twice.
func TestAnAgentServesTheGoldenMetrics(t *testing.T) {
	golden := goldenMetrics(t)
	if types := metricType.FindAllStringSubmatch(golden, -1); len(types) != len(metricTypes(golden)) {
		t.Fatal("a metric is introduced twice")
	}
	b := startLive(t, memory.New(memory.Config{}), "agent-a")
	mustCreate(t, b, "orders", 1)
	rec := httptest.NewRecorder()
	metrics.Handler(b.Metrics).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	served, want := metricTypes(rec.Body.String()), metricTypes(golden)
	for name, kind := range served {
		if want[name] != kind {
			t.Errorf("%s is a %s, and in the golden file %q", name, kind, want[name])
		}
		delete(want, name)
	}
	// The rest is of the bucket and the cache, which the command that starts
	// an agent has.
	for name := range want {
		if !strings.HasPrefix(name, "pipberry_store_") && !strings.HasPrefix(name, "pipberry_cache_") && name != "pipberry_budget_used_ratio" && name != "pipberry_estimated_cost_usd_total" {
			t.Errorf("%s is in the golden file, and no agent serves it", name)
		}
	}
}

// allMetrics are the names and types an agent and a collector serve.
func allMetrics(t testing.TB) map[string]string {
	t.Helper()
	m := collect.NewMeters()
	m.Ran(collect.Outcome{Segments: gc.Report{Code: core.OK}}, time.Now())
	rec := httptest.NewRecorder()
	metrics.Handler(m.Metrics).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := metricTypes(goldenMetrics(t))
	maps.Copy(out, metricTypes(rec.Body.String()))
	return out
}

func TestEveryMetricIsDocumented(t *testing.T) {
	raw, err := os.ReadFile("../../docs/operations/metrics.md")
	if err != nil {
		t.Fatal(err)
	}
	served, documented := allMetrics(t), map[string]bool{}
	for line := range strings.Lines(string(raw)) {
		names := regexp.MustCompile("`(pipberry_[a-z_]+)`").FindAllStringSubmatch(line, -1)
		for _, n := range names {
			documented[n[1]] = true
			switch kind := served[n[1]]; {
			case kind == "":
				t.Errorf("%s is documented, and nobody serves it", n[1])
			case strings.HasPrefix(line, "| `"+n[1]) && !strings.Contains(line, "| "+kind+" |"):
				t.Errorf("%s is a %s: %s", n[1], kind, line)
			}
		}
	}
	for name := range served {
		if !documented[name] {
			t.Errorf("%s is not documented", name)
		}
	}
}
