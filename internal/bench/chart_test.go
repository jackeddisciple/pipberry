package bench

import (
	"encoding/xml"
	"errors"
	"io"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

// drawn is a result with a median of 10 ms for each step of a and 100 ms for
// each of b.
func drawn(engine string, more time.Duration) *Result {
	r := &Result{ID: "B-01", Plan: "b01", Axes: []string{"a", "b"}, Environment: Environment{Engine: engine}}
	for i, a := range []string{"1", "2", "3"} {
		for j, b := range []string{"x & y", "z"} {
			p := PointResult{Point: Point{Do: Append, Values: []string{a, b}}}
			for _, off := range []time.Duration{-1, 0, 7} {
				run := &Run{}
				run.Latency.Record(time.Duration(10*(i+1)+100*j)*time.Millisecond + off*time.Millisecond + more)
				p.Runs = append(p.Runs, run)
			}
			r.Points = append(r.Points, p)
		}
	}
	return r
}

var column1 = regexp.MustCompile(`<path class="s([0-9])" d="M[0-9.]+ ([0-9.]+)V([0-9.]+)q0 -([0-9.]+)`)

// heights are those of the columns, in the order they are drawn.
func heights(t *testing.T, svg string) (series []string, high []float64) {
	d := xml.NewDecoder(strings.NewReader(svg))
	for {
		if _, err := d.Token(); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("%v in\n%s", err, svg)
		}
	}
	for _, m := range column1.FindAllStringSubmatch(svg, -1) {
		n := make([]float64, 3)
		for i := range n {
			n[i], _ = strconv.ParseFloat(m[i+2], 64)
		}
		series, high = append(series, m[1]), append(high, n[0]-n[1]+n[2])
	}
	return series, high
}

func TestColumnsAreAsHighAsTheirMedians(t *testing.T) {
	ours, theirs := drawn("pipberry v1", 0), drawn("Kafka 4", 50*time.Millisecond)
	for name, tc := range map[string]struct {
		chart   Chart
		results []*Result
		want    []float64
		legend  []string
	}{
		"one series":          {Chart{Title: "T", X: "a", Y: []string{"p50"}, At: map[string]string{"b": "z"}}, []*Result{ours}, []float64{110, 120, 130}, nil},
		"one for each axis":   {Chart{Title: "T", X: "a", Y: []string{"p50"}, By: "b"}, []*Result{ours}, []float64{10, 110, 20, 120, 30, 130}, []string{"x &amp; y", "z"}},
		"one for each column": {Chart{Title: "T", X: "b", Y: []string{"p50", "max"}, At: map[string]string{"a": "2"}}, []*Result{ours}, []float64{20, 20, 120, 120}, []string{"p50", "slowest"}},
		"one for each system": {Chart{Title: "T", X: "a", Y: []string{"p50"}, By: "system", At: map[string]string{"b": "z"}}, []*Result{ours, theirs}, []float64{110, 160, 120, 170, 130, 180}, []string{"pipberry v1", "Kafka 4"}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := tc.chart.check(ours.Axes, []Point{ours.Points[0].Point, ours.Points[1].Point, ours.Points[2].Point, ours.Points[3].Point}); err != nil {
				t.Fatal(err)
			}
			svg, err := tc.chart.SVG(tc.results, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, high := heights(t, svg)
			if len(high) != len(tc.want) {
				t.Fatalf("%d columns, want %d:\n%s", len(high), len(tc.want), svg)
			}
			for i := range high {
				// Buckets of the histogram are up to 1/64 wide.
				if ratio := high[i] / high[0] / (tc.want[i] / tc.want[0]); ratio < 0.95 || ratio > 1.05 {
					t.Errorf("column %d is %.0f high next to %.0f, want %v to %v", i, high[i], high[0], tc.want[i], tc.want[0])
				}
			}
			for _, name := range tc.legend {
				if !strings.Contains(svg, ">"+name+"</text>") {
					t.Errorf("no legend for %s", name)
				}
			}
		})
	}
}

func TestWhatIsNoChart(t *testing.T) {
	points := []Point{{Values: []string{"1", "x"}}}
	for want, c := range map[string]Chart{
		"needs a title":           {X: "a", Y: []string{"p50"}},
		"split by another":        {Title: "T", X: "a", Y: []string{"p50", "p99"}, By: "b"},
		"x and by are axes":       {Title: "T", X: "c", Y: []string{"p50"}},
		"does not say which b":    {Title: "T", X: "a", Y: []string{"p50"}},
		"no point like that":      {Title: "T", X: "a", Y: []string{"p50"}, At: map[string]string{"b": "y"}},
		"nothing to show is call": {Title: "T", X: "a", Y: []string{"speed"}, By: "b"},
	} {
		if err := c.check([]string{"a", "b"}, points); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%+v: %v, want %q", c, err, want)
		}
	}
	if _, err := (Chart{Title: "T", X: "a", Y: []string{"p50"}, By: "b"}).SVG([]*Result{{Axes: []string{"a", "b"}}}, nil); err == nil {
		t.Error("a chart of nothing")
	}
}

func TestLargeNumbersAreCutShort(t *testing.T) {
	for v, want := range map[float64]string{0: "0", 43.04: "43.0", 1024: "1024", 9_999: "9999", 10_253: "10k", 58_374: "58k", 808_058: "808k", 999_700: "1M", 1_000_000: "1M", 3_596_918: "3.6M"} {
		if got := brief(v); got != want {
			t.Errorf("%v is %q, want %q", v, got, want)
		}
	}
	for v, want := range map[float64]string{0: "0", 0.2: "0.2", 0.6000000000000001: "0.6", 2.5: "2.5", 80: "80", 100: "100", 1250: "1250", 200_000: "200k", 1_500_000: "1.5M"} {
		if got := mark(v); got != want {
			t.Errorf("%v on the axis is %q, want %q", v, got, want)
		}
	}
}

func TestTicksAreRound(t *testing.T) {
	for top, want := range map[float64]float64{0: 1, 1: 0.2, 9: 2, 11: 2.5, 99: 20, 101: 25, 260: 100, 1098: 250, 65656: 20000} {
		if got := tick(top); got != want {
			t.Errorf("up to %v in steps of %v, want %v", top, got, want)
		}
	}
}
