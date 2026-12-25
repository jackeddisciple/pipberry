package soak

import (
	"encoding/xml"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/config"
)

// made is the result of a soak that went well for some hours.
func made(ran time.Duration) *Result {
	p := NewPlan(7, ran)
	r := &Result{
		Schema: Schema, Started: time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC), Plan: p, Settings: map[string]string{"read.cache": "64MiB"},
		Ran: config.Duration(ran), Sent: 200_000, Acked: 199_900, Unclear: 80, Landed: 30, Refused: 20, Read: 201_000, Members: 40, Reread: 5000, Rereads: 9,
		Totals: map[string]float64{"requests unclear": 41}, Errors: map[string]int{}, Troubles: p.Troubles(),
		Audit: &Audit{Complete: true, Took: config.Duration(time.Second), Groups: 5, Commits: 1000, Segments: 900, Consumers: 8},
	}
	r.Environment.Machine, r.Environment.Engine, r.Environment.Store = "Toaster", "pipberry test", "minio"
	r.Latency.Record(300 * time.Millisecond)
	for i := range r.Troubles {
		r.Troubles[i].Slowest = config.Duration(time.Duration(i) * time.Second)
	}
	for at := p.Sample; at <= r.Ran; at += p.Sample {
		all := map[string]Usage{"a": {Memory: 100 << 20, Goroutines: 80}, "c": {Memory: 90 << 20}, collector: {Memory: 30 << 20}}
		if at.D() < time.Hour {
			all["a"] = Usage{Memory: 50 << 20, Goroutines: 80}
		}
		r.Samples = append(r.Samples, Sample{At: at, Acked: 10, Processes: all, Objects: map[string]int{"commits": 12_345, "segments": 9}, Bytes: 1 << 20})
	}
	return r
}

func TestWhatASoakHasToKeepTo(t *testing.T) {
	last := func(r *Result, u Usage) {
		for i := range r.Samples {
			if r.Samples[i].At > r.Ran-config.Duration(time.Hour) {
				r.Samples[i].Processes["a"] = u
			}
		}
	}
	for name, tc := range map[string]struct {
		spoil func(*Result)
		fails string
	}{
		"all is well":             {func(*Result) {}, ""},
		"a finding":               {func(r *Result) { r.Found = 1 }, "records lost"},
		"nothing was read":        {func(r *Result) { r.Read = 0 }, "records lost"},
		"no audit":                {func(r *Result) { r.Audit = nil }, "the verifier finds"},
		"half an audit":           {func(r *Result) { r.Audit.Complete = false }, "the verifier finds"},
		"an audit with an error":  {func(r *Result) { r.Audit.Found = 1 }, "the verifier finds"},
		"as many failures as may": {func(r *Result) { r.Unclear = 180 }, ""},
		"one more":                {func(r *Result) { r.Unclear = 181 }, "fail for good"},
		"an impossible state":     {func(r *Result) { r.Totals["alerts impossible_state"] = 1 }, "alerts"},
		"trouble with the store":  {func(r *Result) { r.Totals["alerts uncertain"] = 9 }, ""},
		"as much memory as may":   {func(r *Result) { last(r, Usage{Memory: 110 << 20, Goroutines: 88}) }, ""},
		"more":                    {func(r *Result) { last(r, Usage{Memory: 111 << 20, Goroutines: 80}) }, "growth of the memory"},
		"more goroutines":         {func(r *Result) { last(r, Usage{Memory: 100 << 20, Goroutines: 89}) }, "growth of its goroutines"},
		"less memory":             {func(r *Result) { last(r, Usage{Memory: 10 << 20, Goroutines: 8}) }, ""},
	} {
		r := made(5 * time.Hour)
		tc.spoil(r)
		var failed []string
		for _, c := range r.Checks() {
			if !c.OK {
				failed = append(failed, c.What)
			}
		}
		if got := strings.Join(failed, "; "); (got == "") != (tc.fails == "") || !strings.Contains(got, tc.fails) || len(failed) > 1 || r.OK() != (got == "") {
			t.Errorf("%s: failed %q, want %q", name, got, tc.fails)
		}
	}
	if r := made(time.Minute); !r.OK() {
		t.Error("a short one cannot tell about memory")
	}
}

func TestAResultSurvivesItsFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "new", "r.json")
	r := made(5 * time.Hour)
	if err := r.Write(file); err != nil {
		t.Fatal(err)
	}
	got, err := Read(file)
	if err != nil {
		t.Fatal(err)
	}
	a, _, err := r.Report("x.json", "x")
	b, _, err2 := got.Report("x.json", "x")
	if err := errors.Join(err, err2); err != nil || a != b {
		t.Fatalf("%v\n%s", err, cmp.Diff(a, b))
	}
	if r.Schema++; r.Write(file) != nil {
		t.Fatal("not written")
	}
	if _, err := Read(file); err == nil {
		t.Fatal("read a schema it does not know")
	}
}

func TestTheReport(t *testing.T) {
	r := made(5 * time.Hour)
	r.Findings, r.Found = []string{"orders/1: record 3 of writer 0 was acknowledged at offset 9 and is not there"}, 7
	uncounted := &r.Samples[len(r.Samples)/2-1]
	uncounted.Objects, uncounted.Bytes = nil, 0
	page, charts, err := r.Report("results/minio.json", "b15")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"# B-15: 5 hours of load and trouble", "| 25m | 50 MiB |",
		"| Appends that fail for good | 0.1% | 0.05% (100 of 200000) | ✓ |",
		"| Records lost, doubled, changed or out of order, and everything else that must not happen | 0 | 7 | **failed** |",
		"the first 1 of 7:", "- `orders/1: record 3 of writer 0 was acknowledged",
		"![Memory of the agents and the collector](b15/memory.svg)", "![Objects in the bucket](b15/bucket.svg)",
		"| 5 hours | 100 MiB | 80 | 12,345 | 9 | 0 | 1 | 0 |", "| 2.5 hours | 100 MiB | 80 | ? | ? | ? | ? | 0 |",
		"found nothing wrong", "Generated from `results/minio.json`",
	} {
		if !strings.Contains(page, want) {
			t.Errorf("the page does not say %q:\n%s", want, page)
		}
	}
	if len(charts) != 2 {
		t.Fatalf("%d charts", len(charts))
	}
	for name, svg := range charts {
		for d := xml.NewDecoder(strings.NewReader(svg)); ; {
			if _, err := d.Token(); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}
	}
	// There is no agent b in it, which is no line and not one at zero.
	if !strings.Contains(charts["memory.svg"], `<path class="l l1" d=""/>`) {
		t.Error("an agent that was down has a line")
	}
}

func TestTheReportSaysWhatWritersNeverLearned(t *testing.T) {
	for unclear, want := range map[uint64]string{
		0:    "The writers learned what became of every one. The group",
		1234: "What became of 1,234 of them the writers never learned, and 56 of those turned out to be in the log, once. The group",
	} {
		r := made(5 * time.Hour)
		r.Unclear, r.Landed = unclear, min(unclear, 56)
		page, _, err := r.Report("x.json", "x")
		if err != nil || !strings.Contains(strings.ReplaceAll(page, "\n", " "), want) {
			t.Errorf("%d unclear: %v, the page does not say %q:\n%s", unclear, err, want, page)
		}
	}
}

func TestDurationsAreWrittenAsPeopleDo(t *testing.T) {
	for d, want := range map[time.Duration]string{
		time.Hour: "1h", 90 * time.Minute: "1h30m", 10 * time.Minute: "10m", 62*time.Second + 520*time.Millisecond: "1m2.5s",
		30 * time.Second: "30s", 1234 * time.Millisecond: "1.23s", 360_444 * time.Microsecond: "360.4ms", 0: "0s",
	} {
		if got := short(d); got != want {
			t.Errorf("%v is %q, not %q", d, got, want)
		}
	}
	for d, want := range map[time.Duration]string{
		20 * time.Minute: "20m", 59*time.Minute + 59*time.Second: "59m59s", time.Hour + 27*time.Second: "1 hour", 90 * time.Minute: "1.5 hours", 24 * time.Hour: "24 hours",
	} {
		if got := hours(d); got != want {
			t.Errorf("%v is %q, not %q", d, got, want)
		}
	}
}

func TestWhatKeysAreFor(t *testing.T) {
	for key, want := range map[string]string{
		"cg/orders.g0/log/00000000000000000001.json": "commits", "cg/orders.g0/ckpt/9.json": "other", "cg/orders.g0/hint.json": "other",
		"seg/2026/01/01/00/a-1-X.seg": "segments", "groups/soak/orders/0/log/00000000000000000001.json": "offsets", "cluster.json": "other",
	} {
		if got := kindOf(key); got != want {
			t.Errorf("%s is one of %s, not %s", key, got, want)
		}
	}
}
