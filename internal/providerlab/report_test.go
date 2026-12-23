package providerlab

import (
	"bytes"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// ran is a run in which everything passed, then changed.
func ran(n int, variant string, change func(map[string]*Result)) Source {
	r := &Record{
		Schema: RecordSchema, Run: fmt.Sprintf("run-%d%s", n, variant), Provider: "minio", Variant: variant, SuiteRevision: "abc1234", Engine: "1",
		Started: time.Date(2026, 12, 23, n, 0, 0, 0, time.UTC), Params: Params{Trials: 100, Writers: 8, EndToEnd: time.Minute},
	}
	by := map[string]*Result{}
	for _, s := range Suites() {
		by[s.ID] = &Result{Suite: s.ID, Status: Pass, Trials: 100, Counts: map[string]uint64{}}
	}
	by["PL-01Q"].Status = Skipped
	by["PL-07"].Counts["resolved_by_readback"] = 100
	by["PL-14"].Latency = map[string]Dist{"put_small": {N: 100 * n, Us: [len(Quantiles)]uint64{100, 200, 300, 400 * uint64(n), 500, 600, 700, 800, 900, 1000}}}
	if change != nil {
		change(by)
	}
	for _, s := range Suites() {
		r.Results = append(r.Results, *by[s.ID])
	}
	return Source{File: fmt.Sprintf("docs/evidence/providers/minio-%d%s.json", n, variant), Record: r}
}

func with(id string, s Status) func(map[string]*Result) {
	return func(by map[string]*Result) {
		by[id].Status = s
		if s == Fail {
			by[id].Violations = 3
		}
	}
}

func only(s Source, id string) Source {
	res, _ := s.Result(id)
	s.Results = []Result{res}
	return s
}

func collected(t *testing.T, s ...Source) []Runs {
	t.Helper()
	runs, err := Collect(s)
	if err != nil {
		t.Fatal(err)
	}
	return runs
}

func TestAVerdictTakesTwoRunsThatAgree(t *testing.T) {
	for name, c := range map[string]struct {
		runs []Source
		want store.Verdict
		why  string
	}{
		"two agree":                     {[]Source{ran(1, "", nil), ran(2, "", nil)}, store.Supported, "2 runs agree"},
		"one run":                       {[]Source{ran(1, "", nil)}, store.Experimental, "it takes two"},
		"half of the second is missing": {[]Source{ran(1, "", nil), only(ran(2, "", nil), "PL-15")}, store.Experimental, "run once, and it takes two that agree: PL-01, PL-02"},
		"a third for the chaos run":     {[]Source{ran(1, "", nil), ran(2, "", nil), only(ran(3, "", nil), "PL-15")}, store.Supported, "3 runs agree"},
		"C1 broken once":                {[]Source{ran(1, "", nil), ran(2, "", with("PL-01", Fail))}, store.Unsupported, "failed PL-01 on minio"},
		"C2 broken":                     {[]Source{ran(1, "", with("PL-04", Fail)), ran(2, "", nil)}, store.Unsupported, "PL-04"},
		"the log lost records":          {[]Source{ran(1, "", with("PL-15", Fail)), ran(2, "", nil)}, store.Unsupported, "PL-15"},
		"C1 broken on a variant":        {[]Source{ran(1, "", nil), ran(2, "", nil), ran(3, "versioned", with("PL-02", Fail))}, store.Unsupported, "PL-02 on minio, versioned"},
		"broken below quorum":           {[]Source{ran(1, "", nil), ran(2, "", nil), ran(3, "four nodes", with("PL-01Q", Fail))}, store.Unsupported, "PL-01Q on minio, four nodes"},
		"no answer once":                {[]Source{ran(1, "", nil), ran(2, "", with("PL-05", Inconclusive))}, store.Experimental, "PL-05 inconclusive"},
		"no fault proxy":                {[]Source{ran(1, "", with("PL-07", Skipped)), ran(2, "", with("PL-07", Skipped))}, store.Experimental, "PL-07 skipped"},
		"skipped once":                  {[]Source{ran(1, "", with("PL-15", Skipped)), ran(2, "", nil)}, store.Experimental, "it takes two that agree: PL-15"},
		"LIST lags":                     {[]Source{ran(1, "", with("PL-06", Fail)), ran(2, "", with("PL-06", Fail))}, store.Supported, "2 runs agree"},
		"no conditional multipart":      {[]Source{ran(1, "", with("PL-09", Recorded)), ran(2, "", with("PL-09", Recorded))}, store.Supported, "2 runs agree"},
		"only a variant":                {[]Source{ran(1, "versioned", nil)}, store.NotTested, "no run on a plain bucket"},
		"they differ on what is left":   {[]Source{ran(1, "", with("PL-06", Fail)), ran(2, "", nil)}, store.Experimental, "disagree on PL-06"},
	} {
		if v, why := Verdict(collected(t, c.runs...)); v != c.want || !strings.Contains(why, c.why) {
			t.Errorf("%s: %s, %q; want %s, %q", name, v, why, c.want, c.why)
		}
	}
}

func TestOnlyResultsOfTheSameSuitesAreCompared(t *testing.T) {
	other := ran(2, "", nil)
	other.SuiteRevision = "def5678"
	for want, s := range map[string][]Source{
		"run both again":    {ran(1, "", nil), other},
		"are the same run":  {ran(1, "", nil), ran(1, "", nil)},
		"no results to rep": nil,
	} {
		if _, err := Collect(s); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("want %q, got %v", want, err)
		}
	}
}

func TestSendingMoreThanProjectedIsReported(t *testing.T) {
	sent := func(gets, again, elsewhere uint64) func(map[string]*Result) {
		return func(by map[string]*Result) {
			by["PL-04"].Projected, by["PL-04"].Used, by["PL-04"].Counts["ambiguous"] = store.Usage{Get: 10}, store.Usage{Get: gets}, again
			by["PL-05"].Projected, by["PL-05"].Used = store.Usage{Get: 10}, store.Usage{Get: elsewhere}
		}
	}
	runs := collected(t, ran(1, "", sent(11, 0, 5)), ran(2, "", sent(11, 1, 5)), ran(3, "", sent(13, 2, 5)), ran(4, "", sent(12, 2, 9)))
	want := []string{"run-1 PL-04", "run-3 PL-04", "run-4 all suites"}
	if got := runs[0].Overspent(); !slices.Equal(got, want) {
		t.Fatalf("%q", got)
	}
	if page := Doc(runs, nil, "docs/evidence/providers"); !strings.Contains(page, "More was sent than projected: run-1 PL-04, run-3 PL-04, run-4 all suites.") {
		t.Error("and the page is silent about it")
	}
}

func TestAProfileKeepsWhatPeopleWroteInIt(t *testing.T) {
	raw, err := os.ReadFile("../../profiles/minio.yaml")
	if err != nil {
		t.Fatal(err)
	}
	runs := collected(t, ran(1, "", nil), ran(2, "", nil), ran(3, "versioned", nil))
	got, err := UpdateProfile(raw, runs)
	if err != nil {
		t.Fatal(err)
	}
	again, err := UpdateProfile(got, runs)
	if err != nil || !bytes.Equal(got, again) {
		t.Fatalf("writing it twice changes it: %v\n%s", err, cmp.Diff(string(got), string(again)))
	}
	human := func(b []byte) string {
		s := string(b)
		before, _, _ := strings.Cut(s, "suite_revision:")
		_, after, _ := strings.Cut(s, "documented:")
		documented, _, _ := strings.Cut(after, "observed:")
		return before + documented
	}
	if d := cmp.Diff(human(raw), human(got)); d != "" {
		t.Errorf("it touched what is not its own:\n%s", d)
	}
	p, err := store.ParseProfile(got)
	if err != nil {
		t.Fatal(err)
	}
	o := p.Observed
	if p.Verdict.AuthoritativeMode != store.Supported || p.Measured != "2026-12-23" || p.SuiteRevision != "abc1234" {
		t.Errorf("%+v", p)
	}
	if o.CreateIfAbsent != (store.RaceTrials{Trials: 200, Writers: 8}) || o.ReadAfterCreate.Trials != 400 || o.AmbiguousResolution != (store.ResolutionTrials{Trials: 200, ResolvedByReadback: 200}) {
		t.Errorf("%+v", o)
	}
	// 100 samples at 0.4 ms and 200 at 0.8 ms.
	if l := o.LatencyMS["put_small"]; l.P50 != store.Known(1) || l.P99 != store.Known(1) {
		t.Errorf("%+v", l)
	}
	if d := pool([]Dist{{N: 100, Us: [len(Quantiles)]uint64{3: 400}}, {N: 200, Us: [len(Quantiles)]uint64{3: 800}}}); d.N != 300 || d.Us[3] != 667 {
		t.Errorf("%+v", d)
	}

	r2, err := os.ReadFile("../../profiles/cloudflare-r2.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := UpdateProfile(r2, runs); err == nil {
		t.Error("results of minio went into the profile of another provider")
	}
	broken, err := UpdateProfile(raw, collected(t, ran(1, "", with("PL-01", Fail))))
	if err != nil {
		t.Fatal(err)
	}
	if p, err := store.ParseProfile(broken); err != nil || p.Verdict.AuthoritativeMode != store.Unsupported || p.Observed.CreateIfAbsent.MultipleWinners != 3 {
		t.Errorf("%+v %v", p, err)
	}
}

func TestThePageClaimsOnlyWhatWasTested(t *testing.T) {
	page := Doc(collected(t, ran(1, "", nil), ran(2, "", nil)), []string{"cloudflare-r2", "minio"}, "docs/evidence/providers")
	for _, want := range []string{
		"| C1 create-if-absent (PL-01, PL-02) | pass (400) | not tested |",
		"| C1 below quorum (PL-01Q) | not tested | not tested |",
		"| Cloudflare R2 | not tested | no results |",
		"| MinIO | supported | 2 runs agree |",
		"[run-1](providers/minio-1.json)",
		"Suites abc1234, engine 1.",
	} {
		if !strings.Contains(page, want) {
			t.Errorf("no %q in\n%s", want, page)
		}
	}
	some := Doc(collected(t, ran(1, "", nil), only(ran(2, "four nodes", nil), "PL-01")), []string{"minio"}, "docs/evidence/providers")
	if !strings.Contains(some, "| MinIO | hung up |") || strings.Contains(some, "| MinIO, four nodes | hung up |") {
		t.Errorf("a suite that did not run has numbers, or one that did has none:\n%s", some)
	}
}

func TestLatencyGoesToTheSimulator(t *testing.T) {
	timed := func(small, large uint64, throttled bool) func(map[string]*Result) {
		return func(by map[string]*Result) {
			at := func(us uint64) Dist {
				d := Dist{N: 100}
				for i := range d.Us {
					d.Us[i] = us + uint64(i)
				}
				return d
			}
			by["PL-14"].Latency = map[string]Dist{"get_small": at(small), "put_small": at(2 * small), "list": at(small), "get_large": at(large), "put_large": at(3 * large)}
			if throttled {
				by["PL-11"].Counts["throttled_from_per_s"], by["PL-11"].Counts["clean_per_s"] = 800, 400
			}
		}
	}
	raw, err := collected(t, ran(1, "", timed(1000, 9000, false)), ran(2, "", timed(3000, 11000, true)))[0].Calibration()
	if err != nil {
		t.Fatal(err)
	}
	c, err := sim.ParseCalibration(raw)
	if err != nil {
		t.Fatal(err)
	}
	want := &sim.Calibration{Provider: "minio", SuiteRevision: "abc1234", Date: "2026-12-23", Samples: 200, Store: sim.MeasuredSpec{
		Get: ramp(2000), Put: ramp(4000), List: ramp(2000), PerMiB: ((10000 - 2000) + (30000 - 4000)) / 2, ThrottlePerS: 400,
	}}
	if diff := cmp.Diff(want, c); diff != "" {
		t.Error(diff)
	}

	if _, err := collected(t, ran(1, "", nil))[0].Calibration(); err == nil || !strings.Contains(err.Error(), "no latency of get_small") {
		t.Errorf("half a measurement: %v", err)
	}
	none := func(by map[string]*Result) { by["PL-14"].Latency = nil }
	if raw, err := collected(t, ran(1, "", none))[0].Calibration(); raw != nil || err != nil {
		t.Errorf("without PL-14: %q %v", raw, err)
	}
}

func ramp(from int64) sim.Micros {
	out := make(sim.Micros, len(sim.Points))
	for i := range out {
		out[i] = from + int64(i)
	}
	return out
}

func TestTheLabMeasuresTheQuantilesTheSimulatorTakes(t *testing.T) {
	if diff := cmp.Diff(sim.Points[:], Quantiles[:]); diff != "" {
		t.Error(diff)
	}
}
