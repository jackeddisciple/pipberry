package collect

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/metrics"
)

func scrape(t *testing.T, m *Meters) map[string]float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	metrics.Handler(m.Metrics).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	samples, err := metrics.Read(rec.Body)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, s := range samples {
		name := s.Name
		for _, l := range []string{"class", "result"} {
			if v, ok := s.Labels[l]; ok {
				name += " " + v
			}
		}
		out[name] = s.Value
	}
	return out
}

func wants(t *testing.T, when string, got, want map[string]float64) {
	t.Helper()
	for name, v := range want {
		if have, ok := got[name]; !ok || have != v {
			t.Errorf("%s: %s is %v (there: %t), want %v", when, name, have, ok, v)
		}
	}
}

// What was deleted adds up over runs, what is left is as of the last one.
func TestMetersAddUpWhatWentAndShowWhatIsLeft(t *testing.T) {
	m := NewMeters()
	got := scrape(t, m)
	wants(t, "before a run", got, map[string]float64{"pipberry_gc_deleted_bytes_total orphan": 0, "pipberry_gc_runs_total ok": 0, "pipberry_gc_runs_total failed": 0})
	for name := range got {
		if strings.HasPrefix(name, "pipberry_orphan_segments") || strings.HasPrefix(name, "pipberry_gc_last") {
			t.Errorf("%s before a run", name)
		}
	}
	m.Verdict(gc.Verdict{Why: gc.Orphan, Bytes: 10})
	m.Verdict(gc.Verdict{Why: gc.Orphan, Bytes: 100, Failed: true})
	m.Verdict(gc.Verdict{Why: gc.Trimmed, Bytes: 1000})
	m.Verdict(gc.Verdict{Why: gc.Open, Bytes: 10000})
	at := time.Unix(1_800_000_000, 0)
	m.Ran(Outcome{
		Segments: gc.Report{Code: core.OK, Orphans: gc.Count{Segments: 2}, Trimmed: gc.Count{Segments: 1}, Open: gc.Count{Segments: 1}, Unreadable: gc.Count{Segments: 3}},
		Logs:     &gc.PruneReport{Code: core.OK, Deleted: 7}, Uploads: &UploadReport{Aborted: 2},
	}, at)
	left := map[string]float64{
		"pipberry_orphan_segments collectable": 1, "pipberry_orphan_segments open_slot": 1, "pipberry_orphan_segments unreadable": 3,
		"pipberry_gc_deleted_bytes_total orphan": 10, "pipberry_gc_deleted_bytes_total trimmed": 1000,
		"pipberry_gc_deleted_objects_total orphan": 1, "pipberry_gc_deleted_objects_total trimmed": 1, "pipberry_gc_deleted_objects_total pruned": 7, "pipberry_gc_deleted_objects_total upload": 2,
		"pipberry_gc_runs_total ok": 1, "pipberry_gc_runs_total failed": 0, "pipberry_gc_last_success_timestamp_seconds": 1_800_000_000,
	}
	wants(t, "after one", scrape(t, m), left)

	// One that ended early knows nothing about what is left.
	m.Ran(Outcome{Segments: gc.Report{Code: core.Unavailable}}, at.Add(time.Hour))
	left["pipberry_gc_runs_total failed"] = 1
	wants(t, "after one that failed", scrape(t, m), left)

	m.Verdict(gc.Verdict{Why: gc.Orphan, Bytes: 100})
	m.Ran(Outcome{Segments: gc.Report{Code: core.OK, Orphans: gc.Count{Segments: 1}}}, at.Add(2*time.Hour))
	wants(t, "after the next", scrape(t, m), map[string]float64{
		"pipberry_orphan_segments collectable": 0, "pipberry_orphan_segments open_slot": 0, "pipberry_gc_deleted_bytes_total orphan": 110,
		"pipberry_gc_runs_total ok": 2, "pipberry_gc_last_success_timestamp_seconds": 1_800_007_200,
	})
}

func TestADryRunLeavesWhatItFinds(t *testing.T) {
	m := NewMeters()
	m.Verdict(gc.Verdict{Why: gc.Orphan, Bytes: 10, DryRun: true})
	m.Ran(Outcome{Segments: gc.Report{Code: core.OK, DryRun: true, Orphans: gc.Count{Segments: 1}}, Logs: &gc.PruneReport{Code: core.OK, DryRun: true, Records: 5}}, time.Unix(1, 0))
	wants(t, "a dry run", scrape(t, m), map[string]float64{
		"pipberry_orphan_segments collectable": 1, "pipberry_gc_deleted_bytes_total orphan": 0, "pipberry_gc_deleted_objects_total orphan": 0, "pipberry_gc_deleted_objects_total pruned": 0,
	})
}
